package io.pushq;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import org.junit.jupiter.api.Test;

/**
 * {@code software.amazon.awssdk:s3} is an optional dependency: everything but
 * {@code io.pushq.s3.S3Store} must work without it on the classpath.
 */
class OptionalAwsDependencyTest {

    private static URLClassLoader withoutAws() throws Exception {
        String cp = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        List<URL> urls = new ArrayList<>();
        for (String entry : cp.split(File.pathSeparator)) {
            String norm = entry.replace('\\', '/');
            if (entry.isEmpty() || norm.contains("/software/amazon/") || norm.contains("awssdk")) {
                continue;
            }
            urls.add(Paths.get(entry).toUri().toURL());
        }
        return new URLClassLoader(urls.toArray(new URL[0]), ClassLoader.getPlatformClassLoader());
    }

    @Test
    void fallbackWorksWithoutTheAwsSdk() throws Exception {
        try (URLClassLoader loader = withoutAws()) {
            assertThrows(ClassNotFoundException.class,
                    () -> loader.loadClass("software.amazon.awssdk.services.s3.S3Client"));

            @SuppressWarnings("unchecked")
            Callable<String> probe = (Callable<String>) loader.loadClass("io.pushq.NoAwsProbe")
                    .getDeclaredConstructor().newInstance();
            // Jackson's module discovery uses the context class loader.
            Thread self = Thread.currentThread();
            ClassLoader previous = self.getContextClassLoader();
            self.setContextClassLoader(loader);
            try {
                assertEquals("DEFERRED 1 1", probe.call());
            } finally {
                self.setContextClassLoader(previous);
            }

            // Only S3Store itself needs the SDK.
            Throwable e = assertThrows(Throwable.class, () -> loader.loadClass("io.pushq.s3.S3Store")
                    .getMethod("builder").invoke(null));
            Throwable cause = e instanceof InvocationTargetException ? e.getCause() : e;
            assertTrue(cause instanceof NoClassDefFoundError, String.valueOf(cause));
        }
    }
}
