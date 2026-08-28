// Package buildrunner compiles/bundles a task's source file into a
// target-platform binary inside an ephemeral Docker container, one per
// language toolchain. It's the generator's counterpart to
// internal/taskrunner: taskrunner runs a binary, buildrunner produces one.
// Requires the generator to have access to a Docker daemon, e.g. via the
// host's docker.sock mounted into the generator container.
package buildrunner

import (
	"archive/tar"
	"bytes"
	"context"
	"fmt"
	"io"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/pkg/stdcopy"
)

// langSpec is one language's build recipe: the image its toolchain lives in,
// the source path to copy the uploaded file to inside the container, the
// shell command that compiles/bundles it, and where that command leaves the
// resulting artifact.
type langSpec struct {
	image      string
	sourcePath string
	outputPath string
	command    string
}

// languages is informed by the manual builds validated by hand before this
// package existed: g++/gcc static linking for C/C++, GraalVM native-image
// for Java (slow, but paid once at build time — fully decoupled from worker
// execution latency), and PyInstaller/pkg to bundle an interpreter for the
// two languages that don't compile to a native binary on their own.
var languages = map[string]langSpec{
	"go": {
		image:      "golang:1.26-alpine",
		sourcePath: "/src/main.go",
		outputPath: "/out/bin",
		command:    "CGO_ENABLED=0 go build -o /out/bin /src/main.go",
	},
	"c": {
		image:      "gcc:13",
		sourcePath: "/src/main.c",
		outputPath: "/out/bin",
		command:    "mkdir -p /out && gcc -O2 -static -o /out/bin /src/main.c",
	},
	"cpp": {
		image:      "gcc:13",
		sourcePath: "/src/main.cpp",
		outputPath: "/out/bin",
		command:    "mkdir -p /out && g++ -O2 -static -o /out/bin /src/main.cpp",
	},
	"java": {
		image:      "ghcr.io/graalvm/native-image-community:21",
		sourcePath: "/src/Main.java",
		outputPath: "/out/bin",
		command:    "mkdir -p /out /classes && javac /src/Main.java -d /classes && native-image -cp /classes Main /out/bin",
	},
	"python": {
		image:      "python:3.12-slim",
		sourcePath: "/src/main.py",
		outputPath: "/out/bin",
		command:    "pip install --quiet pyinstaller && pyinstaller --onefile --distpath /out --name bin /src/main.py",
	},
	"javascript": {
		image:      "node:18",
		sourcePath: "/src/main.js",
		outputPath: "/out/bin",
		command:    "npm install -g @yao-pkg/pkg --silent && pkg /src/main.js --targets node18-linux-${GENERATOR_ARCH:-x64} --output /out/bin",
	},
}

// SupportedLanguages reports whether language has a build recipe.
func SupportedLanguages(language string) bool {
	_, ok := languages[language]
	return ok
}

type Result struct {
	Binary []byte
	Log    []byte
}

type Runner struct {
	cli      *client.Client
	platform string // e.g. "linux/arm64" — must match the worker fleet's architecture.
}

// New constructs a Runner that builds for platform (a Docker platform
// string like "linux/arm64"), matching the architecture of the worker
// fleet that will eventually execute the compiled binaries. A generator
// deployment only targets one architecture at a time — a documented
// single-arch assumption, not a general multi-arch build matrix.
func New(platform string) (*Runner, error) {
	cli, err := client.NewClientWithOpts(client.FromEnv, client.WithAPIVersionNegotiation())
	if err != nil {
		return nil, fmt.Errorf("create docker client: %w", err)
	}
	return &Runner{cli: cli, platform: platform}, nil
}

// Build pulls language's toolchain image for the runner's target platform,
// copies source into the container at the language's expected path, runs
// its compile/bundle command, and copies the resulting artifact back out.
// The combined stdout/stderr is always returned (even on failure) so the
// caller can upload it as a build log for debugging.
func (r *Runner) Build(ctx context.Context, language string, source []byte) (*Result, error) {
	spec, ok := languages[language]
	if !ok {
		return nil, fmt.Errorf("unsupported language %q", language)
	}

	if err := r.pull(ctx, spec.image); err != nil {
		return nil, err
	}

	// No explicit platform here: pull already resolved spec.image to the
	// runner's target platform locally, so ContainerCreate's image lookup
	// by name finds that platform-specific record without needing to state
	// it again.
	resp, err := r.cli.ContainerCreate(ctx, &container.Config{
		Image: spec.image,
		Cmd:   []string{"sh", "-c", spec.command},
	}, nil, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("create container: %w", err)
	}
	containerID := resp.ID
	cleanup := func() {
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}

	tarball, err := tarSingleFile(spec.sourcePath, source)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("build source tar: %w", err)
	}
	if err := r.cli.CopyToContainer(ctx, containerID, "/", tarball, container.CopyToContainerOptions{}); err != nil {
		cleanup()
		return nil, fmt.Errorf("copy source into container: %w", err)
	}

	logOutput, exitCode, err := r.startWaitCollect(ctx, containerID)
	if err != nil {
		return &Result{Log: logOutput}, err
	}
	if exitCode != 0 {
		return &Result{Log: logOutput}, fmt.Errorf("build exited non-zero (%d)", exitCode)
	}

	binary, err := r.copyFromContainer(ctx, containerID, spec.outputPath)
	if err != nil {
		return &Result{Log: logOutput}, fmt.Errorf("extract build artifact: %w", err)
	}

	return &Result{Binary: binary, Log: logOutput}, nil
}

func (r *Runner) pull(ctx context.Context, imageName string) error {
	pullReader, err := r.cli.ImagePull(ctx, imageName, image.PullOptions{Platform: r.platform})
	if err != nil {
		return fmt.Errorf("pull image %s: %w", imageName, err)
	}
	_, _ = io.Copy(io.Discard, pullReader)
	return pullReader.Close()
}

// startWaitCollect starts an already-created container, waits for it to
// exit (or ctx to be cancelled), and returns its combined stdout/stderr and
// exit code. The container is always removed afterward.
func (r *Runner) startWaitCollect(ctx context.Context, containerID string) ([]byte, int64, error) {
	defer func() {
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}()

	if err := r.cli.ContainerStart(ctx, containerID, container.StartOptions{}); err != nil {
		return nil, 0, fmt.Errorf("start container: %w", err)
	}

	statusCh, errCh := r.cli.ContainerWait(ctx, containerID, container.WaitConditionNotRunning)
	var exitCode int64
	select {
	case err := <-errCh:
		if err != nil {
			return nil, 0, fmt.Errorf("wait for container: %w", err)
		}
	case status := <-statusCh:
		exitCode = status.StatusCode
	}

	logs, err := r.cli.ContainerLogs(context.Background(), containerID, container.LogsOptions{ShowStdout: true, ShowStderr: true})
	if err != nil {
		return nil, exitCode, fmt.Errorf("get container logs: %w", err)
	}
	defer logs.Close()

	var buf bytes.Buffer
	if _, err := stdcopy.StdCopy(&buf, &buf, logs); err != nil && err != io.EOF {
		return nil, exitCode, fmt.Errorf("read container logs: %w", err)
	}

	return buf.Bytes(), exitCode, nil
}

// copyFromContainer pulls a single file at path out of a (stopped)
// container's filesystem via CopyFromContainer, which returns a tar stream
// — the read-side mirror of tarSingleFile/CopyToContainer.
func (r *Runner) copyFromContainer(ctx context.Context, containerID, path string) ([]byte, error) {
	reader, _, err := r.cli.CopyFromContainer(ctx, containerID, path)
	if err != nil {
		return nil, fmt.Errorf("copy from container: %w", err)
	}
	defer reader.Close()

	tr := tar.NewReader(reader)
	if _, err := tr.Next(); err != nil {
		return nil, fmt.Errorf("read artifact tar header: %w", err)
	}
	return io.ReadAll(tr)
}

// tarSingleFile builds a tar archive containing one file at path, the
// format CopyToContainer requires.
func tarSingleFile(path string, content []byte) (*bytes.Buffer, error) {
	var buf bytes.Buffer
	tw := tar.NewWriter(&buf)
	hdr := &tar.Header{
		Name: path,
		Mode: 0o644,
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
