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
	"strings"

	"github.com/docker/docker/api/types/container"
	"github.com/docker/docker/api/types/image"
	"github.com/docker/docker/client"
	"github.com/docker/docker/errdefs"
	"github.com/docker/docker/pkg/stdcopy"
)

// langSpec is one language's build recipe: the image its toolchain lives in,
// the source path to copy the uploaded file to inside the container, the
// shell command that compiles/bundles it (may contain the {{ARCH}}
// placeholder, substituted with the runner's target arch), and where that
// command leaves the resulting artifact.
//
// execImage is the image the *compiled artifact* needs to run in — usually
// empty, meaning "runs anywhere" (a genuinely static binary), but set for
// languages whose output is a dynamically-linked bootloader/interpreter
// bundle (PyInstaller, pkg, a non-static native-image build): that binary
// is linked against the build image's libc (glibc, for all of these), so
// running it in the worker's musl-based default image (alpine) fails with
// "exec: no such file or directory" — not a missing file, but the kernel
// unable to find the ELF interpreter. Setting execImage tells the worker to
// run this task in a libc-compatible image instead of its own default.
type langSpec struct {
	image      string
	execImage  string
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
		execImage:  "ghcr.io/graalvm/native-image-community:21",
		sourcePath: "/src/Main.java",
		outputPath: "/out/bin",
		// javac only requires the filename to match the class name for a
		// *public* class, and native-image needs the exact class name
		// regardless — so this can't just hardcode "Main" the way the
		// source path does. Instead: extract whatever class name the
		// uploaded source actually declares, rename the file to match (safe
		// even if it's already right), then use that name for both javac
		// and native-image.
		command: "mkdir -p /out /classes " +
			"&& CLASS=$(grep -oE '(public[[:space:]]+)?class[[:space:]]+[A-Za-z_][A-Za-z0-9_]*' /src/Main.java | tail -1 | awk '{print $NF}') " +
			"&& mv /src/Main.java /src/$CLASS.java " +
			"&& javac /src/$CLASS.java -d /classes " +
			"&& native-image -cp /classes $CLASS /out/bin",
	},
	"python": {
		image:      "python:3.12-slim",
		execImage:  "python:3.12-slim",
		sourcePath: "/src/main.py",
		outputPath: "/out/bin",
		// PyInstaller shells out to objdump (from binutils) to inspect
		// shared libraries when bundling — not present in the slim base
		// image, so install it first.
		command: "apt-get update -qq && apt-get install -y -qq --no-install-recommends binutils >/dev/null " +
			"&& pip install --quiet pyinstaller " +
			"&& pyinstaller --onefile --distpath /out --name bin /src/main.py",
	},
	"javascript": {
		image:      "node:18",
		execImage:  "node:18",
		sourcePath: "/src/main.js",
		outputPath: "/out/bin",
		command:    "npm install -g @yao-pkg/pkg --silent && pkg /src/main.js --targets node18-linux-{{ARCH}} --output /out/bin",
	},
}

// SupportedLanguages reports whether language has a build recipe.
func SupportedLanguages(language string) bool {
	_, ok := languages[language]
	return ok
}

// ExecImage returns the Docker image the given language's compiled
// artifact needs to run in, or "" if it's self-contained (a static binary
// that runs in any image, including the worker's own default).
func ExecImage(language string) string {
	return languages[language].execImage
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
	command := strings.ReplaceAll(spec.command, "{{ARCH}}", nodeArch(r.platform))
	resp, err := r.cli.ContainerCreate(ctx, &container.Config{
		Image: spec.image,
		// Entrypoint is set explicitly, not left to the image's own default
		// — Cmd alone only replaces CMD, so on an image with a baked-in
		// ENTRYPOINT (e.g. GraalVM's native-image-community, which defaults
		// to running native-image itself), "sh -c <command>" would be
		// appended as arguments to that instead of actually running a
		// shell. Overriding Entrypoint here forces this to run as a plain
		// shell command regardless of what any given build image assumes.
		Entrypoint: []string{"sh", "-c"},
		Cmd:        []string{command},
	}, nil, nil, nil, "")
	if err != nil {
		return nil, fmt.Errorf("create container: %w", err)
	}
	containerID := resp.ID
	// The container has to survive through copyFromContainer at the end —
	// the artifact only exists inside it until then — so removal is
	// deferred here rather than left to startWaitCollect.
	defer func() {
		_ = r.cli.ContainerRemove(context.Background(), containerID, container.RemoveOptions{Force: true})
	}()

	tarball, err := tarSingleFile(spec.sourcePath, source)
	if err != nil {
		return nil, fmt.Errorf("build source tar: %w", err)
	}
	if err := r.cli.CopyToContainer(ctx, containerID, "/", tarball, container.CopyToContainerOptions{}); err != nil {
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

// nodeArch maps a Docker platform string (e.g. "linux/arm64") to the arch
// component pkg's --targets flag expects (e.g. "arm64"), which uses Node's
// own naming rather than Docker's — they agree for arm64 but not always in
// general, so this is an explicit table rather than a blind substring split.
func nodeArch(platform string) string {
	switch platform {
	case "linux/arm64":
		return "arm64"
	case "linux/amd64":
		return "x64"
	default:
		return "x64"
	}
}

// pull fetches imageName only if it isn't already cached locally for the
// runner's target platform — every build otherwise re-pulls its toolchain
// image, pure overhead once the daemon already has it. The architecture
// check (not just presence) matters here specifically because, unlike
// taskrunner, this always requests a pinned platform: a same-named image
// cached for the wrong arch (e.g. pulled manually for local testing) would
// otherwise be silently treated as good enough.
func (r *Runner) pull(ctx context.Context, imageName string) error {
	if inspect, err := r.cli.ImageInspect(ctx, imageName); err == nil {
		if inspect.Architecture == archOf(r.platform) {
			return nil
		}
	} else if !errdefs.IsNotFound(err) {
		return fmt.Errorf("inspect image %s: %w", imageName, err)
	}

	pullReader, err := r.cli.ImagePull(ctx, imageName, image.PullOptions{Platform: r.platform})
	if err != nil {
		return fmt.Errorf("pull image %s: %w", imageName, err)
	}
	_, _ = io.Copy(io.Discard, pullReader)
	return pullReader.Close()
}

// archOf extracts the arch component from a Docker platform string (e.g.
// "linux/arm64" -> "arm64"), matching what ImageInspect reports.
func archOf(platform string) string {
	if i := strings.LastIndex(platform, "/"); i >= 0 {
		return platform[i+1:]
	}
	return platform
}

// startWaitCollect starts an already-created container, waits for it to
// exit (or ctx to be cancelled), and returns its combined stdout/stderr and
// exit code. Unlike taskrunner's equivalent, it does NOT remove the
// container — Build still needs to copyFromContainer it afterward; that
// happens once in Build's own deferred cleanup instead.
func (r *Runner) startWaitCollect(ctx context.Context, containerID string) ([]byte, int64, error) {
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
