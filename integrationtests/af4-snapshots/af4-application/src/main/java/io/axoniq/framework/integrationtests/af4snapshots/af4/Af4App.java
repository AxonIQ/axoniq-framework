/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package io.axoniq.framework.integrationtests.af4snapshots.af4;

import com.thoughtworks.xstream.XStream;
import org.axonframework.axonserver.connector.AxonServerConfiguration;
import org.axonframework.axonserver.connector.AxonServerConnectionManager;
import org.axonframework.config.Configuration;
import org.axonframework.config.DefaultConfigurer;
import org.axonframework.serialization.FixedValueRevisionResolver;
import org.axonframework.serialization.json.JacksonSerializer;
import org.axonframework.serialization.xml.XStreamSerializer;

import java.io.BufferedReader;
import java.io.FileDescriptor;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * An Axon Framework 4 application driven through standard input, one command per line, answering each on standard
 * output with a line starting with {@code OK} or {@code ERR}:
 * <ul>
 *     <li>{@code open <bank|savings|loan> <id>}</li>
 *     <li>{@code deposit <bank|savings|loan> <id> <amount>}, answered with the resulting balance and the number of
 *     events applied while sourcing the account</li>
 *     <li>{@code snapshot <bank|savings|loan> <id>}, taking a snapshot of the account; Axon Framework 4 stores it
 *     without waiting for Axon Server to acknowledge it</li>
 *     <li>{@code latest-snapshot <bank|savings|loan> <id>}, answered with the sequence of the latest snapshot Axon
 *     Server returns for the account, or {@code none}</li>
 *     <li>{@code quit}</li>
 * </ul>
 * Snapshots are written with XStream, the Axon Framework 4 default; events with Jackson.
 *
 * @author John Hendrikx
 */
public final class Af4App {

    private Af4App() {
    }

    /**
     * Runs the application.
     *
     * @param args the Axon Server address to connect to, as {@code host:port}, optionally followed by a revision to
     *             write all snapshots with, as after changing the revision of the aggregates
     * @throws IOException if reading standard input fails
     */
    public static void main(String[] args) throws IOException {
        // standard output is the protocol with the test driving this application, not a log; logs go to standard error
        PrintStream out = new PrintStream(new FileOutputStream(FileDescriptor.out), true, StandardCharsets.UTF_8);
        XStream xStream = new XStream();

        xStream.allowTypesByWildcard(new String[]{"io.axoniq.framework.integrationtests.af4snapshots.**"});

        Configuration configuration = DefaultConfigurer.defaultConfiguration()
                .configureSerializer(c -> args.length > 1
                        ? XStreamSerializer.builder()
                                           .xStream(xStream)
                                           .revisionResolver(new FixedValueRevisionResolver(args[1]))
                                           .build()
                        : XStreamSerializer.builder().xStream(xStream).build())
                .configureEventSerializer(c -> JacksonSerializer.defaultSerializer())
                .configureMessageSerializer(c -> JacksonSerializer.defaultSerializer())
                .registerComponent(AxonServerConfiguration.class, c -> {
                    AxonServerConfiguration axonServer = new AxonServerConfiguration();

                    axonServer.setServers(args[0]);
                    axonServer.setComponentName("af4-app");
                    axonServer.setContext("default");

                    return axonServer;
                })
                .configureAggregate(BankAccount.class)
                .configureAggregate(SavingsAccount.class)
                .configureAggregate(LoanAccount.class)
                .buildConfiguration();

        configuration.start();
        out.println("READY");

        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, StandardCharsets.UTF_8));

        for (String line = in.readLine(); line != null && !line.equals("quit"); line = in.readLine()) {
            try {
                out.println(handle(configuration, line.trim().split(" ")));
            }
            catch (Exception e) {
                out.println("ERR " + e.getClass().getSimpleName() + ": " + e.getMessage());
            }
        }

        configuration.shutdown();
    }

    private static String handle(Configuration configuration, String[] command) {
        String type = command[1];
        String id = command[2];

        return switch (command[0]) {
            case "open" -> {
                configuration.commandGateway().sendAndWait(switch (type) {
                    case "bank" -> new Accounts.OpenBankAccount(id);
                    case "savings" -> new Accounts.OpenSavingsAccount(id);
                    default -> new Accounts.OpenLoanAccount(id);
                });
                Accounts.takeSourced();

                yield "OK";
            }
            case "deposit" -> {
                long amount = Long.parseLong(command[3]);
                Accounts.takeSourced();

                Long balance = configuration.commandGateway().sendAndWait(switch (type) {
                    case "bank" -> new Accounts.DepositIntoBankAccount(id, amount);
                    case "savings" -> new Accounts.DepositIntoSavingsAccount(id, amount);
                    default -> new Accounts.DepositIntoLoanAccount(id, amount);
                });

                yield "OK " + balance + " " + Accounts.takeSourced();
            }
            case "latest-snapshot" -> {
                List<Long> sequences = new ArrayList<>();

                configuration.getComponent(AxonServerConnectionManager.class)
                             .getConnection("default")
                             .eventChannel()
                             .loadSnapshots(id, Long.MAX_VALUE, 1)
                             .asStream()
                             .forEach(snapshot -> sequences.add(snapshot.getAggregateSequenceNumber()));

                yield sequences.isEmpty() ? "OK none" : "OK " + sequences.getFirst();
            }
            case "snapshot" -> {
                configuration.snapshotter().scheduleSnapshot(switch (type) {
                    case "bank" -> BankAccount.class;
                    case "savings" -> SavingsAccount.class;
                    default -> LoanAccount.class;
                }, id);

                yield "OK";
            }
            default -> throw new IllegalArgumentException("Unknown command: " + command[0]);
        };
    }
}
