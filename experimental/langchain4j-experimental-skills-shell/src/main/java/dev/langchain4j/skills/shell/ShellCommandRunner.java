package dev.langchain4j.skills.shell;

import dev.langchain4j.internal.DefaultExecutorProvider;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.UncheckedIOException;
import java.nio.file.Path;
import java.util.ArrayDeque;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static dev.langchain4j.internal.Utils.getOrDefault;

class ShellCommandRunner {

    static final int DEFAULT_TIMEOUT_SECONDS = 30;
    private static final int DEFAULT_MAX_TIMEOUT_SECONDS = 5 * 60;
    private static final int DEFAULT_MAX_OUTPUT_BYTES = 10 * 1024 * 1024; // 10 MB
    private static final long MIN_OUTPUT_WAIT_NANOS = TimeUnit.SECONDS.toNanos(1);

    record Result(int exitCode, String stdOut, String stdErr) {
        boolean isSuccess() {
            return exitCode == 0;
        }
    }

    static class TimeoutException extends IOException {

        private final String partialStdOut;
        private final String partialStdErr;

        TimeoutException(String message, String partialStdOut, String partialStdErr) {
            super(message);
            this.partialStdOut = partialStdOut;
            this.partialStdErr = partialStdErr;
        }

        String partialStdOut() {
            return partialStdOut;
        }

        String partialStdErr() {
            return partialStdErr;
        }
    }

    static Result run(String command, Path workingDirectory, Integer timeoutSeconds)
            throws IOException, InterruptedException {
        return run(command, workingDirectory, timeoutSeconds, DEFAULT_MAX_OUTPUT_BYTES, DefaultExecutorProvider.getDefaultExecutor());
    }

    static Result run(String command, Path workingDirectory, Integer timeoutSeconds, int maxOutputBytes)
            throws IOException, InterruptedException {
        return run(command, workingDirectory, timeoutSeconds, maxOutputBytes, DefaultExecutorProvider.getDefaultExecutor());
    }

    static Result run(String command,
                      Path workingDirectory, Integer timeoutSeconds, Executor executor)
            throws IOException, InterruptedException {
        return run(command, workingDirectory, timeoutSeconds, DEFAULT_MAX_OUTPUT_BYTES, executor);
    }

    static Result run(String command,
                      Path workingDirectory,
                      Integer timeoutSeconds,
                      int maxOutputBytes,
                      Executor executor)
            throws IOException, InterruptedException {

        List<String> shellCommand = isWindows()
                ? List.of("cmd", "/c", command)
                : List.of("sh", "-c", command);

        ProcessBuilder pb = new ProcessBuilder(shellCommand);
        if (workingDirectory != null) {
            pb.directory(workingDirectory.toFile());
        }

        Process process = pb.start();
        try {
            AtomicBoolean timedOut = new AtomicBoolean(false);

            OutputTail stdOut = new OutputTail(maxOutputBytes);
            OutputTail stdErr = new OutputTail(maxOutputBytes);
            CompletableFuture<Void> outputFuture = CompletableFuture.allOf(
                    CompletableFuture.runAsync(
                            () -> readStreamUnchecked(process.getInputStream(), stdOut, timedOut), executor),
                    CompletableFuture.runAsync(
                            () -> readStreamUnchecked(process.getErrorStream(), stdErr, timedOut), executor));

            timeoutSeconds = getOrDefault(timeoutSeconds, DEFAULT_TIMEOUT_SECONDS);
            if (timeoutSeconds > DEFAULT_MAX_TIMEOUT_SECONDS) {
                timeoutSeconds = DEFAULT_MAX_TIMEOUT_SECONDS;
            }

            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(timeoutSeconds);
            boolean finished = process.waitFor(timeoutSeconds, TimeUnit.SECONDS)
                    && waitForOutput(outputFuture, Math.max(deadline - System.nanoTime(), MIN_OUTPUT_WAIT_NANOS));

            if (!finished) {
                timedOut.set(true);
                try {
                    process.descendants().forEach(ProcessHandle::destroyForcibly);
                } catch (Exception ignored) {
                }
                try {
                    process.destroyForcibly();
                } catch (Exception ignored) {
                }
                try {
                    process.getInputStream().close();
                } catch (IOException ignored) {
                }
                try {
                    process.getOutputStream().close();
                } catch (IOException ignored) {
                }
                try {
                    process.getErrorStream().close();
                } catch (IOException ignored) {
                }
                try {
                    waitForOutput(outputFuture, TimeUnit.SECONDS.toNanos(2));
                } catch (IOException ignored) {
                }
                throw new TimeoutException(
                        "Command timed out after " + timeoutSeconds + " seconds",
                        stdOut.toString(),
                        stdErr.toString()
                );
            }

            return new Result(process.exitValue(), stdOut.toString(), stdErr.toString());
        } catch (TimeoutException e) {
            throw e;
        } catch (Exception e) {
            process.destroyForcibly();
            throw e;
        }
    }

    /**
     * Waits until both output streams are read to the end. This can take longer than the command itself:
     * a background process started by the command inherits its output streams and keeps them open.
     *
     * @return {@code false} if the streams are still open after the given time
     */
    private static boolean waitForOutput(Future<Void> outputFuture, long timeoutNanos)
            throws IOException, InterruptedException {
        try {
            outputFuture.get(timeoutNanos, TimeUnit.NANOSECONDS);
            return true;
        } catch (java.util.concurrent.TimeoutException e) {
            return false;
        } catch (ExecutionException e) {
            Throwable cause = e.getCause();
            if (cause instanceof UncheckedIOException uncheckedIOException) {
                cause = uncheckedIOException.getCause();
            }
            throw new IOException("Failed to read process output", cause);
        }
    }

    private static void readStreamUnchecked(InputStream is, OutputTail output, AtomicBoolean timedOut) {
        try {
            readStream(is, output, timedOut);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    private static void readStream(InputStream is, OutputTail output, AtomicBoolean timedOut) throws IOException {
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(is))) {
            String line;
            while ((line = reader.readLine()) != null) {
                output.addLine(line);
            }
        } catch (IOException e) {
            if (timedOut.get()) {
                // Stream closed because process was destroyed on timeout — return what we have
            } else {
                throw e; // Real I/O error on the happy path - propagate
            }
        }
    }

    /**
     * Keeps the last lines of an output stream. The lines read so far are available
     * even if the thread that reads the stream is still blocked.
     */
    private static class OutputTail {

        private final int maxBytes;
        private final ArrayDeque<String> lines = new ArrayDeque<>();
        private int totalLines = 0;
        private int bytesInDeque = 0;

        OutputTail(int maxBytes) {
            this.maxBytes = maxBytes;
        }

        synchronized void addLine(String line) {
            totalLines++;
            int lineBytes = line.length() + 1; // approximate (newline)
            lines.addLast(line);
            bytesInDeque += lineBytes;

            // Evict oldest lines until we are within the limit
            while (bytesInDeque > maxBytes && lines.size() > 1) {
                String evicted = lines.removeFirst();
                bytesInDeque -= evicted.length() + 1;
            }
        }

        @Override
        public synchronized String toString() {
            int droppedLines = totalLines - lines.size();
            StringBuilder sb = new StringBuilder();
            if (droppedLines > 0) {
                sb.append("[truncated: showing last ").append(lines.size())
                        .append(" of ").append(totalLines).append(" lines]\n");
            }

            for (String line : lines) {
                if (!sb.isEmpty() && sb.charAt(sb.length() - 1) != '\n') {
                    sb.append('\n');
                }
                sb.append(line);
            }
            return sb.toString();
        }
    }

    private static boolean isWindows() {
        return System.getProperty("os.name", "").toLowerCase().startsWith("win");
    }
}
