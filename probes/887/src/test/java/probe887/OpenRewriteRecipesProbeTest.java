package probe887;

import org.junit.jupiter.api.*;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.jar.JarEntry;
import java.util.jar.JarFile;

/**
 * Page, tip at the top: "Much of this is mechanical work that OpenRewrite recipes can do for you." Searches every file
 * of the recipe jar. EventGateway is the control: a type the recipes know.
 */
class OpenRewriteRecipesProbeTest {

    @Test
    void recipesForEventSchedulers() throws Exception {
        Path jar = List.of(System.getProperty("java.class.path").split(java.io.File.pathSeparator)).stream()
                       .filter(entry -> entry.contains("axon-migration")).map(Path::of).findFirst().orElseThrow();
        for (String type : List.of("EventScheduler", "ScheduleToken", "EventGateway")) {
            long files = 0;
            try (JarFile file = new JarFile(jar.toFile())) {
                for (JarEntry entry : file.stream().toList()) {
                    if (new String(file.getInputStream(entry).readAllBytes(), StandardCharsets.ISO_8859_1)
                            .contains(type)) {
                        files++;
                    }
                }
            }
            System.out.println("PROBE recipes: " + files + " files of " + jar.getFileName() + " mention " + type);
        }
        Assertions.assertTrue(Files.exists(jar));
    }
}
