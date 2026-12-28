package com.partitioninglab.series;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.OffsetDateTime;
import java.time.temporal.ChronoUnit;

/** O que um teste observou: vai para o console e para um arquivo, que vira a evidência do episódio. */
public final class Evidence {

    private final Path file;

    private Evidence(Path file) {
        this.file = file;
    }

    /** Começa o arquivo do zero, para que ele tenha só a última execução. */
    public static Evidence of(String episode, String name) {
        Path file = Path.of(System.getProperty("evidence.dir", "build/evidence"), episode, name + ".txt");
        try {
            Files.createDirectories(file.getParent());
            Files.writeString(file, "# " + episode + "/" + name + ", " + OffsetDateTime.now().truncatedTo(ChronoUnit.SECONDS)
                    + ", " + KafkaLab.IMAGE + "\n");
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return new Evidence(file);
    }

    public void line(String format, Object... args) {
        String text = args.length == 0 ? format : String.format(format, args);
        System.out.println(text);
        try {
            Files.writeString(file, text + "\n", StandardOpenOption.APPEND);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
