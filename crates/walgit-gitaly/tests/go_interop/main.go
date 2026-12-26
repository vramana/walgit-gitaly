// Interop check: Gitaly's own Go client (as Workhorse and gitlab-shell use it) against
// walgit-gitaly. Usage: interop <host:port> <storage> <relative_path> <workdir>
package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	gitalyclient "gitlab.com/gitlab-org/gitaly/v19/client"
	"gitlab.com/gitlab-org/gitaly/v19/proto/go/gitalypb"
	"gitlab.com/gitlab-org/gitaly/v19/streamio"
)

func pkt(s string) string { return fmt.Sprintf("%04x%s", len(s)+4, s) }

func must(err error, what string) {
	if err != nil {
		fmt.Fprintf(os.Stderr, "FAIL %s: %v\n", what, err)
		os.Exit(1)
	}
}

func check(ok bool, what string, detail string) {
	if !ok {
		fmt.Fprintf(os.Stderr, "FAIL %s: %s\n", what, detail)
		os.Exit(1)
	}
	fmt.Printf("ok   %s\n", what)
}

func main() {
	addr, storage, relPath, workdir := os.Args[1], os.Args[2], os.Args[3], os.Args[4]
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	logger := logrus.New()
	logger.SetOutput(io.Discard)
	reg := gitalyclient.NewSidechannelRegistry(logrus.NewEntry(logger))
	conn, err := gitalyclient.DialSidechannel(ctx, "tcp://"+addr, reg)
	must(err, "dial")
	defer conn.Close()

	repo := &gitalypb.Repository{StorageName: storage, RelativePath: relPath, GlRepository: "project-1"}
	smart := gitalypb.NewSmartHTTPServiceClient(conn)

	// 1. InfoRefs over the multiplexed connection.
	stream, err := smart.InfoRefsUploadPack(ctx, &gitalypb.InfoRefsRequest{Repository: repo})
	must(err, "InfoRefsUploadPack")
	adv, err := io.ReadAll(streamio.NewReader(func() ([]byte, error) {
		resp, err := stream.Recv()
		return resp.GetData(), err
	}))
	must(err, "InfoRefsUploadPack read")
	check(strings.Contains(string(adv), "refs/heads/main"), "InfoRefsUploadPack", string(adv))

	// 2. PostUploadPackWithSidechannel, exactly like Workhorse's copyOverSidechannel.
	upload := func(body string) ([]byte, *gitalypb.PostUploadPackWithSidechannelResponse) {
		var out bytes.Buffer
		cctx, waiter := reg.Register(ctx, func(c gitalyclient.SidechannelConn) error {
			if _, err := io.Copy(c, strings.NewReader(body)); err != nil {
				return err
			}
			if err := c.CloseWrite(); err != nil {
				return err
			}
			_, err := io.Copy(&out, c)
			return err
		})
		defer waiter.Close()
		resp, err := smart.PostUploadPackWithSidechannel(cctx, &gitalypb.PostUploadPackWithSidechannelRequest{
			Repository: repo, GitProtocol: "version=2",
		})
		must(err, "PostUploadPackWithSidechannel")
		must(waiter.Close(), "sidechannel waiter")
		return out.Bytes(), resp
	}
	lsRefs, _ := upload(pkt("command=ls-refs\n") + pkt("agent=git/interop\n") + "0001" + pkt("symrefs\n") + "0000")
	check(strings.Contains(string(lsRefs), "symref-target:refs/heads/main"), "ls-refs over sidechannel", string(lsRefs))
	var mainOid string
	for _, line := range strings.Split(string(lsRefs), "\n") {
		if strings.HasSuffix(line, " refs/heads/main") {
			mainOid = line[4:44]
		}
	}
	check(mainOid != "", "main oid", string(lsRefs))

	// A full fetch: several MiB through the sidechannel (yamux flow control).
	pack, resp := upload(pkt("command=fetch\n") + pkt("agent=git/interop\n") + "0001" +
		pkt("ofs-delta\n") + pkt("no-progress\n") + pkt("want "+mainOid+"\n") + pkt("done\n") + "0000")
	check(bytes.Contains(pack, []byte("PACK")) && len(pack) > 3<<20, "fetch over sidechannel",
		fmt.Sprintf("%d bytes", len(pack)))
	check(resp.GetPackfileNegotiationStatistics().GetWants() == 1, "negotiation statistics", resp.String())

	// 3. SSHUploadPackWithSidechannel the way gitlab-shell calls it: v0, client sends a flush
	// right after the advertisement (nothing wanted).
	var stdout, stderr bytes.Buffer
	res, err := gitalyclient.UploadPackWithSidechannelWithResult(ctx, conn, reg,
		strings.NewReader("0000"), &stdout, &stderr,
		&gitalypb.SSHUploadPackWithSidechannelRequest{Repository: repo})
	must(err, "SSHUploadPackWithSidechannel")
	check(res.ExitCode == 0 && strings.Contains(stdout.String(), "refs/heads/main"),
		"SSHUploadPackWithSidechannel", stdout.String()+stderr.String())

	// 4. A big push over the multiplexed gRPC stream (client → server flow control):
	// PostReceivePack with a multi-MiB pack, as Workhorse's ReceivePack sends it.
	cmd := exec.Command("sh", "-c", `set -e
git init -q -b main push && cd push
head -c 4000000 /dev/urandom > big.bin
git add big.bin && git commit -q -m big
git rev-parse HEAD > ../head
git rev-list --objects HEAD | git pack-objects --stdout -q > ../push.pack`)
	cmd.Dir = workdir
	cmd.Env = append(os.Environ(), "GIT_AUTHOR_NAME=a", "GIT_AUTHOR_EMAIL=a@x", "GIT_COMMITTER_NAME=a", "GIT_COMMITTER_EMAIL=a@x", "GIT_CONFIG_NOSYSTEM=1", "HOME="+workdir)
	out, err := cmd.CombinedOutput()
	must(err, "make pack: "+string(out))
	head, _ := os.ReadFile(workdir + "/head")
	packBytes, _ := os.ReadFile(workdir + "/push.pack")
	newOid := strings.TrimSpace(string(head))
	body := pkt(strings.Repeat("0", 40)+" "+newOid+" refs/heads/big\x00report-status side-band-64k\n") + "0000" + string(packBytes)
	var result bytes.Buffer
	rp, err := smart.PostReceivePack(ctx)
	must(err, "PostReceivePack")
	must(rp.Send(&gitalypb.PostReceivePackRequest{Repository: repo, GlId: "user-1", GlRepository: "project-1"}), "PostReceivePack first")
	w := streamio.NewWriter(func(p []byte) error { return rp.Send(&gitalypb.PostReceivePackRequest{Data: p}) })
	_, err = io.Copy(w, strings.NewReader(body))
	must(err, "PostReceivePack send")
	must(rp.CloseSend(), "PostReceivePack close")
	_, err = io.Copy(&result, streamio.NewReader(func() ([]byte, error) {
		resp, err := rp.Recv()
		return resp.GetData(), err
	}))
	must(err, "PostReceivePack recv")
	check(strings.Contains(result.String(), "ok refs/heads/big"), "PostReceivePack big push", result.String())

	// 5. Read it back over SSH (v2 ls-refs through gitlab-shell's client).
	stdout.Reset()
	stderr.Reset()
	res, err = gitalyclient.UploadPackWithSidechannelWithResult(ctx, conn, reg,
		strings.NewReader(pkt("command=ls-refs\n")+"0001"+"0000"), &stdout, &stderr,
		&gitalypb.SSHUploadPackWithSidechannelRequest{Repository: repo, GitProtocol: "version=2"})
	must(err, "SSHUploadPackWithSidechannel v2")
	check(strings.Contains(stdout.String(), newOid+" refs/heads/big"), "pushed ref visible over SSH v2", stdout.String())

	fmt.Println("all interop checks passed")
}
