package com.acme.frauddetector.rules.engine;

import java.io.IOException;
import java.io.InputStream;

import org.springframework.core.io.Resource;
import org.springframework.core.io.ResourceLoader;
import org.springframework.stereotype.Component;

import com.acme.frauddetector.config.FraudProperties;

/**
 * Config source is any Spring Resource: classpath default, file:, or a ConfigMap mount
 * (the "globalconfig" shape). classpath resources carry no revision, so hot reload is
 * a no-op there by design.
 */
@Component
public class RuleConfigSource {

    private final ResourceLoader resourceLoader;
    private final String location;
    private long lastRevision = -2;

    public RuleConfigSource(ResourceLoader resourceLoader, FraudProperties props) {
        this.resourceLoader = resourceLoader;
        this.location = props.rules().configPath();
    }

    public RuleSetSpec load() {
        Resource resource = resourceLoader.getResource(location);
        try (InputStream in = resource.getInputStream()) {
            return RuleConfigParser.parse(in);
        } catch (IOException e) {
            throw new InvalidRuleConfigException("cannot read rules config from " + location + ": " + e);
        }
    }

    public boolean revisionChanged() {
        long revision = currentRevision();
        if (revision == lastRevision) {
            return false;
        }
        lastRevision = revision;
        return true;
    }

    private long currentRevision() {
        try {
            return resourceLoader.getResource(location).lastModified();
        } catch (IOException e) {
            return -1;
        }
    }

    public String location() {
        return location;
    }
}
