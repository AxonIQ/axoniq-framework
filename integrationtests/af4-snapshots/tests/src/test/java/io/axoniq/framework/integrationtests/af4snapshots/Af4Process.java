/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * The Axon Framework 4 application, run as a process of its own and driven through its standard input and output.
 *
 * @author John Hendrikx
 */
final class Af4Process implements AutoCloseable {

    private static final long TIMEOUT_SECONDS = 60;

    private final Process process;
    private final PrintWriter in;
    private final BufferedReader out;
    private final ExecutorService reader = Executors.newSingleThreadExecutor();

    private Af4Process(Process process) {
        this.process = process;
        this.in = new PrintWriter(process.getOutputStream(), true, StandardCharsets.UTF_8);
        this.out = new BufferedReader(new InputStreamReader(process.getInputStream(), StandardCharsets.UTF_8));
    }

    /**
     * Starts the application, connected to the given Axon Server, and waits until it is ready.
     *
     * @param axonServer       the Axon Server address, as {@code host:port}
     * @param snapshotRevision the revision to write all snapshots with, or none for the revisions of the aggregates
     * @return the running application
     * @throws IOException if the application cannot be started or does not become ready
     */
    static Af4Process start(String axonServer, String... snapshotRevision) throws IOException {
        Path log = Path.of(System.getProperty("af4snapshots.work.dir", "target/af4snapshots"),
                           "af4-application-" + UUID.randomUUID() + ".log");
        List<String> command = new ArrayList<>(List.of(
                Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                "-jar", System.getProperty("af4snapshots.af4.jar"),
                axonServer
        ));

        command.addAll(List.of(snapshotRevision));
        Files.createDirectories(log.getParent());

        Process process = new ProcessBuilder(command).redirectError(log.toFile()).start();

        Af4Process af4 = new Af4Process(process);
        String ready = af4.readLine();

        if (!"READY".equals(ready)) {
            af4.close();
            throw new IOException("Axon Framework 4 application did not start, answered [" + ready + "], see " + log);
        }

        return af4;
    }

    /**
     * Sends a command line, and returns the answer.
     *
     * @param command the command line
     * @return the answer, never {@code null}
     * @throws IllegalStateException if the application answers with an error, or not in time
     */
    String send(String command) {
        in.println(command);

        String answer = readLine();

        if (answer == null || !answer.startsWith("OK")) {
            throw new IllegalStateException(
                    "Axon Framework 4 application answered [" + answer + "] to [" + command + "]"
            );
        }

        return answer;
    }

    private String readLine() {
        Future<String> line = reader.submit(out::readLine);

        try {
            return line.get(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for the Axon Framework 4 application", e);
        }
        catch (Exception e) {
            throw new IllegalStateException("No answer from the Axon Framework 4 application", e);
        }
    }

    @Override
    public void close() {
        in.println("quit");

        try {
            if (!process.waitFor(10, TimeUnit.SECONDS)) {
                process.destroy();
            }
        }
        catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            process.destroy();
        }

        reader.shutdownNow();
    }
}
