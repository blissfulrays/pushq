package io.pushq;

import java.io.IOException;
import java.nio.file.Path;
import org.junit.jupiter.api.condition.EnabledIfEnvironmentVariable;
import org.junit.jupiter.api.io.TempDir;

/** {@link FallbackE2E} with a {@link DirectoryStore}. */
@EnabledIfEnvironmentVariable(named = "PUSHQ_BIN", matches = ".+")
class DirectoryStoreFallbackIntegrationTest extends FallbackE2E {

    @TempDir
    Path tmp;

    @Override
    FallbackStore newStore(String name) throws IOException {
        return new DirectoryStore(tmp.resolve(name));
    }
}
