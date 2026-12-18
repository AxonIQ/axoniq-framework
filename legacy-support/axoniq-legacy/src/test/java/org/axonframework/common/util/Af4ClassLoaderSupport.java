/*
 * Copyright (c) 2010-2026. Axoniq B.V.
 *
 * Licensed under the Axoniq Terms of Service (the "Terms"). You may not
 * use this file except in compliance with the Terms, available at
 * https://www.axoniq.io/legal/terms-of-service
 */

package org.axonframework.common.util;

import com.thoughtworks.xstream.XStream;
import org.assertj.core.api.Assertions;

import java.net.MalformedURLException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Path;

/**
 * Runs reflective actions through the child-first class loader that keeps the Axon Framework 4 jars' classes out of
 * the reactor's Axon Framework 5 classes, and builds a {@link XStream} instance configured exactly as Axon
 * Framework 4's {@code XStreamSerializer} would inside it. Shared by tests that compare Axon Framework 4-produced
 * serialized forms against their Axon Framework 5 {@code Converter} counterparts, such as the saga store and deadline
 * manager compatibility tests.
 *
 * @author Steven van Beelen
 */
public final class Af4ClassLoaderSupport {

    private static final Path AF4_MESSAGING_JAR = Path.of("target", "af4-serializer", "axon-messaging-af4.jar");
    private static final Path AF4_MODELLING_JAR = Path.of("target", "af4-serializer", "axon-modelling-af4.jar");
    private static final Path AF4_EVENTSOURCING_JAR =
            Path.of("target", "af4-serializer", "axon-eventsourcing-af4.jar");
    private static final Path AF4_CONFIGURATION_JAR =
            Path.of("target", "af4-serializer", "axon-configuration-af4.jar");
    private static final Path AF4_AXON_SERVER_CONNECTOR_JAR =
            Path.of("target", "af4-serializer", "axon-server-connector-af4.jar");

    private Af4ClassLoaderSupport() {
        // Utility class
    }

    /**
     * Runs the given {@code action} with a class loader that resolves Axon Framework 4 classes from the jars copied by
     * this module's {@code copy-af4-serializer} build step, closing it once {@code action} returns.
     *
     * @param action the action to run with the Axon Framework 4 class loader
     * @param <T>    the type of result produced by {@code action}
     * @return the result of {@code action}
     * @throws Exception whatever reflective or I/O exception {@code action} throws
     */
    public static <T> T withAf4ClassLoader(Af4Action<T> action) throws Exception {
        try (URLClassLoader classLoader = newAf4ClassLoader()) {
            return action.run(classLoader);
        }
    }

    /**
     * Opens a class loader that resolves Axon Framework 4 classes from the jars copied by this module's
     * {@code copy-af4-serializer} build step, for a test that keeps it open across several actions. The caller closes
     * it.
     *
     * @return the Axon Framework 4 class loader
     * @throws MalformedURLException if the jars' paths cannot be turned into URLs
     */
    public static URLClassLoader newAf4ClassLoader() throws MalformedURLException {
        Assertions.assertThat(AF4_MESSAGING_JAR).isRegularFile();
        Assertions.assertThat(AF4_MODELLING_JAR).isRegularFile();
        return new AxonFramework4ClassLoader(AF4_MESSAGING_JAR.toUri().toURL(), AF4_MODELLING_JAR.toUri().toURL());
    }

    /**
     * Opens a class loader like {@link #newAf4ClassLoader()} that also resolves Axon Framework 4's Axon Server
     * connector, with the event sourcing and configuration jars it needs, for tests that run Axon Framework 4's Axon
     * Server clients. The Axon Server connector library and gRPC come from the parent class loader. The caller closes
     * it.
     *
     * @return the Axon Framework 4 class loader with the Axon Server connector
     * @throws MalformedURLException if the jars' paths cannot be turned into URLs
     */
    public static URLClassLoader newAf4AxonServerClassLoader() throws MalformedURLException {
        Path[] jars = {AF4_MESSAGING_JAR, AF4_MODELLING_JAR, AF4_EVENTSOURCING_JAR, AF4_CONFIGURATION_JAR,
                AF4_AXON_SERVER_CONNECTOR_JAR};
        URL[] urls = new URL[jars.length];
        for (int i = 0; i < jars.length; i++) {
            Assertions.assertThat(jars[i]).isRegularFile();
            urls[i] = jars[i].toUri().toURL();
        }
        return new AxonFramework4ClassLoader(urls);
    }

    /**
     * Builds an Axon Framework 4 {@code XStreamSerializer} through the given {@code classLoader} and returns the
     * {@link XStream} instance it configured, with that same {@code classLoader} set on it.
     * <p>
     * Axon Framework 4's alias resolution rewrites an aliased element name to the type's fully qualified name and
     * resolves that through the {@code XStream} instance's own class loader. Without this, that class loader would stay
     * the one active when {@code new XStream()} below ran, rather than the one the Axon Framework 4 classes were loaded
     * from, and resolution would fail even for Axon Framework 4's own types.
     *
     * @param classLoader the class loader to build the Axon Framework 4 {@code XStreamSerializer} through
     * @return the {@link XStream} instance used by the Axon Framework 4 {@code XStreamSerializer}
     * @throws Exception whatever reflective exception the Axon Framework 4 {@code XStreamSerializer.Builder} throws
     */
    public static XStream af4XStream(ClassLoader classLoader) throws Exception {
        Class<?> serializerType = classLoader.loadClass("org.axonframework.serialization.xml.XStreamSerializer");
        Object builder = serializerType.getMethod("builder").invoke(null);
        builder.getClass().getMethod("xStream", XStream.class).invoke(builder, new XStream());
        builder.getClass().getMethod("classLoader", ClassLoader.class).invoke(builder, classLoader);
        Object serializer = builder.getClass().getMethod("build").invoke(builder);
        return (XStream) serializer.getClass().getMethod("getXStream").invoke(serializer);
    }

    /**
     * Constructs an instance of the given Axon Framework 4 {@code className} through the given {@code classLoader},
     * using its {@code (String, Object)} constructor.
     *
     * @param classLoader the class loader to load {@code className} through
     * @param className   the fully qualified name of the Axon Framework 4 class to construct
     * @param type        the first constructor argument
     * @param identifier  the second constructor argument
     * @return the constructed instance
     * @throws Exception whatever reflective exception the constructor call throws
     */
    public static Object construct(ClassLoader classLoader, String className, String type, Object identifier)
            throws Exception {
        Class<?> loadedType = classLoader.loadClass(className);
        Assertions.assertThat(loadedType.getClassLoader())
                  .as("[%s] must resolve from the Axon Framework 4 class loader, not fall back to the parent "
                              + "class loader's Axon Framework 5 class of the same name", className)
                  .isEqualTo(classLoader);
        return loadedType.getConstructor(String.class, Object.class).newInstance(type, identifier);
    }

    /**
     * An action run with an Axon Framework 4 class loader by {@link #withAf4ClassLoader(Af4Action)}.
     *
     * @param <T> the type of result produced by this action
     */
    public interface Af4Action<T> {

        /**
         * Runs this action with the given {@code classLoader}.
         *
         * @param classLoader the class loader to run this action with
         * @return the result of this action
         * @throws Exception whatever reflective or I/O exception this action throws
         */
        T run(ClassLoader classLoader) throws Exception;
    }

    /**
     * Loads {@code org.axonframework.**} classes from the Axon Framework 4 jars first, falling back to the parent
     * class loader for anything they do not contain, such as Axon Framework 5 test fixtures under the same namespace.
     */
    private static final class AxonFramework4ClassLoader extends URLClassLoader {

        private AxonFramework4ClassLoader(URL... af4Jars) {
            super(af4Jars, Af4ClassLoaderSupport.class.getClassLoader());
        }

        @Override
        protected Class<?> loadClass(String name, boolean resolve) throws ClassNotFoundException {
            synchronized (getClassLoadingLock(name)) {
                Class<?> loadedClass = findLoadedClass(name);
                if (loadedClass == null && name.startsWith("org.axonframework.")) {
                    try {
                        loadedClass = findClass(name);
                    } catch (ClassNotFoundException ignored) {
                        // Not shipped in the Axon Framework 4 jar; fall through to the parent class loader below.
                    }
                }
                if (loadedClass == null) {
                    loadedClass = super.loadClass(name, false);
                }
                if (resolve) {
                    resolveClass(loadedClass);
                }
                return loadedClass;
            }
        }

        /**
         * Finds Axon Framework 4's resources first, as its classes, so that a library reading the bytecode of an Axon
         * Framework 4 class, such as JobRunr analyzing a job lambda, reads that class rather than the Axon Framework 5
         * class of the same name.
         */
        @Override
        public URL getResource(String name) {
            if (name.startsWith("org/axonframework/")) {
                URL resource = findResource(name);
                if (resource != null) {
                    return resource;
                }
            }
            return super.getResource(name);
        }
    }
}
