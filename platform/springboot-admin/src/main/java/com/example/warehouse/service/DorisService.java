package com.example.warehouse.service;

import com.example.warehouse.model.CommandResult;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.util.Arrays;
import java.util.List;
import java.util.stream.Collectors;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
public class DorisService {
    private final List<String> sources;
    private final CommandExecutorService executor;
    private final ObjectMapper mapper;

    public DorisService(@Value("${DORIS_TABLES:}") String tables,
                        CommandExecutorService executor, ObjectMapper mapper) {
        this.sources = Arrays.stream(tables.split(",")).map(String::trim).filter(s -> !s.isEmpty())
                .distinct().collect(Collectors.toList());
        this.executor = executor;
        this.mapper = mapper;
    }

    public List<String> sources() {
        return sources;
    }

    public List<String> command(String source, String mode) {
        if (!sources.contains(source) || !source.matches("[a-zA-Z_][a-zA-Z_0-9]*\\.[a-zA-Z_][a-zA-Z_0-9]*")) {
            throw new IllegalArgumentException("Doris source not enabled");
        }
        return Arrays.asList("python3", "-m", "realtime.doris.adapter", source, mode);
    }

    public JsonNode status(String source) {
        CommandResult result = executor.run(command(source, "status"), 20);
        if (result.getExitCode() != 0) {
            throw new IllegalStateException("Doris unavailable or source not published");
        }
        try {
            return mapper.readTree(result.getOutput());
        } catch (IOException ex) {
            throw new IllegalStateException("Invalid Doris status response");
        }
    }
}
