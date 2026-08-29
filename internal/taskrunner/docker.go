// Package taskrunner executes a task's command inside a Docker container,
// enforcing the CPU/memory limits the scheduler already tracks for
// placement — so that bookkeeping is literally true at runtime, not just
// advisory. Requires the worker to have access to a Docker daemon, e.g. via
// the host's docker.sock mounted into the worker container.
package taskrunner

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"
	"github.com/docker/docker/pkg/stdcopy"
)

type Runner struct {
	cli          *client.Client
	defaultImage string
}

func New(defaultImage string) (*Runner, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	return &Runner{cli: cli, defaultImage: defaultImage}, nil
}

type Result struct {
	ExitCode int64
	Output   []byte
}

func resources(cpuMillis, memoryMB int32) container.Resources {
	return container.Resources{
		// cpuMillis is thousandths of a core; NanoCPUs is billionths, so
		// millicores -> nanocpus is *1e6.
		NanoCPUs: int64(cpuMillis) * 1_000_000,
		Memory:   int64(memoryMB) * 1024 * 1024,
	}
}

// Run pulls imageName (falling back to the runner's default when empty),
// creates a container with the given resource limits, runs command in it via
// "sh -c", waits for it to exit (or ctx to be cancelled — the caller is
// expected to derive ctx from the task's declared timeout), and returns its
// combined stdout/stderr and exit code. The container is always removed
// afterward, success or failure.
func (r *Runner) Run(ctx context.Context, imageName, command string, cpuMillis, memoryMB int32) (*Result, error) {
	if imageName == "" {
		imageName = r.defaultImage
	}
	if err := r.pull(ctx, imageName); err != nil {
		return nil, err
	}

	resp, err := r.cli.ContainerCreate(ctx, &container.Config{
		Image: imageName,
		Cmd:   []string{"sh", "-c", command},
	}, &container.HostConfig{
		Resources: resources(cpuMillis, memoryMB),
	}, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("create container: %w", err)
	}

	return r.startWaitCollect(ctx, resp.ID)
}

// RunBinary creates a container from imageName without a shell — Cmd is set
// directly to the path the binary is copied to — then uploads binary into
// the container's own filesystem via the Docker API's CopyToContainer before
// starting it. That sidesteps the fact that the worker process and the task
// container are usually siblings under the same Docker daemon rather than
// sharing a filesystem: a bind mount from the worker's local disk wouldn't
// resolve inside the daemon's view, but CopyToContainer works regardless of
// where the worker itself is running. The image only needs to be able to
// execute the binary (matching libc if dynamically linked, or none at all
// for a static binary and a minimal/scratch image) — no shell or fetch
// tooling required inside it.
func (r *Runner) RunBinary(ctx context.Context, imageName string, binary []byte, cpuMillis, memoryMB int32) (*Result, error) {
	if imageName == "" {
		imageName = r.defaultImage
	}
	if err := r.pull(ctx, imageName); err != nil {
		return nil, err
	}

	const binaryPath = "/task-bin"
	resp, err := r.cli.ContainerCreate(ctx, &container.Config{
		Image: imageName,
		// Entrypoint is set explicitly rather than left to the image's own
		// default. Cmd alone only replaces CMD — on an image with a baked-in
		// ENTRYPOINT (e.g. a generator exec image like GraalVM's
		// native-image-community, whose default ENTRYPOINT is native-image
		// itself), Cmd would be appended as an argument to that instead of
		// actually running the binary. Overriding Entrypoint forces this to
		// run exactly the binary, regardless of what the image assumes.
		Entrypoint: []string{binaryPath},
	}, &container.HostConfig{
		Resources: resources(cpuMillis, memoryMB),
	}, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("create container: %w", err)
	}
	containerID := resp.ID
	// Cleanup on early return; startWaitCollect's own defer takes over once
	// we reach it, so this only fires if CopyToContainer fails first.
	cleanup := func() {
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}

	tarball, err := tarSingleExecutable(binaryPath, binary)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("build artifact tar: %w", err)
	}
	if err := r.cli.CopyToContainer(ctx, containerID, "/", tarball, container.CopyToContainerOptions{}); err != nil {
		cleanup()
		return nil, fmt.Errorf("copy binary into container: %w", err)
	}

	return r.startWaitCollect(ctx, containerID)
}

// pull fetches imageName only if it isn't already present locally — every
// task run otherwise re-pulls its image (the default alpine, or whatever a
// task/build declares), which is pure overhead once the daemon already has
// it cached.
func (r *Runner) pull(ctx context.Context, imageName string) error {
	if _, err := r.cli.ImageInspect(ctx, imageName); err == nil {
		return nil
	} else if !errdefs.IsNotFound(err) {
		return fmt.Errorf("inspect image %s: %w", imageName, err)
	}

	pullReader, err := r.cli.ImagePull(ctx, imageName, image.PullOptions{})
	if err != nil {
		return fmt.Errorf("pull image %s: %w", imageName, err)
	}
	_, _ = io.Copy(io.Discard, pullReader)
	return pullReader.Close()
}

// startWaitCollect starts an already-created container, waits for it to
// exit (or ctx to be cancelled), and returns its combined stdout/stderr and
// exit code. The container is always removed afterward.
func (r *Runner) startWaitCollect(ctx context.Context, containerID string) (*Result, error) {
	defer func() {
		// Use a background context for cleanup — ctx may already be
		// cancelled (timeout/task done) by the time we get here.
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}()

	if err := r.cli.ContainerStart(ctx, containerID, container.StartOptions{}); err != nil {
		return nil, fmt.Errorf("start container: %w", err)
	}

	statusCh, errCh := r.cli.ContainerWait(ctx, containerID, container.WaitConditionNotRunning)
	var exitCode int64
	select {
	case err := <-errCh:
		if err != nil {
			return nil, fmt.Errorf("wait for container: %w", err)
		}
	case status := <-statusCh:
		exitCode = status.StatusCode
	}

	logs, err := r.cli.ContainerLogs(context.Background(), containerID, container.LogsOptions{ShowStdout: true, ShowStderr: true})
	if err != nil {
		return nil, fmt.Errorf("get container logs: %w", err)
	}
	defer logs.Close()

	var buf bytes.Buffer
	if _, err := stdcopy.StdCopy(&buf, &buf, logs); err != nil && err != io.EOF {
		return nil, fmt.Errorf("read container logs: %w", err)
	}

	return &Result{ExitCode: exitCode, Output: buf.Bytes()}, nil
}

// tarSingleExecutable builds a tar archive containing one executable file at
// path, the format CopyToContainer requires.
func tarSingleExecutable(path string, content []byte) (*bytes.Buffer, error) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := &tar.Header{
		Name: path,
		Mode: 0o755,
		Size: int64(len(content)),
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return nil, err
	}
	if _, err := tw.Write(content); err != nil {
		return nil, err
	}
	if err := tw.Close(); err != nil {
		return nil, err
	}
	return &buf, nil
}

func (r *Runner) Close() error {
	return r.cli.Close()
}
