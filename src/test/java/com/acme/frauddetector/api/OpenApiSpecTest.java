package com.acme.frauddetector.api;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.yaml.snakeyaml.Yaml;

import com.acme.frauddetector.domain.Decision;
import com.acme.frauddetector.domain.Outcome;
import com.acme.frauddetector.domain.RuleHit;
import com.acme.frauddetector.domain.Transaction;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * docs/api/openapi.yaml is hand-written, so it can drift from the code. This test is
 * the executable tie between them: paths/methods/response codes/headers must match
 * the controller contract, and the schema field sets must equal the domain record
 * components exactly (reflection) — a renamed or added record field turns CI red
 * until the spec follows.
 */
class OpenApiSpecTest {

    private static Map<String, Object> spec;

    @BeforeAll
    static void loadSpec() throws Exception {
        spec = new Yaml().load(Files.newInputStream(Path.of("docs", "api", "openapi.yaml")));
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> path(String p) {
        return (Map<String, Object>) ((Map<String, Object>) spec.get("paths")).get(p);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> responses(String p, String method) {
        return (Map<String, Object>) ((Map<String, Object>) path(p).get(method)).get("responses");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> schema(String name) {
        return (Map<String, Object>) ((Map<String, Object>)
                ((Map<String, Object>) spec.get("components")).get("schemas")).get(name);
    }

    @Test
    void operationsAndResponseCodesMatchTheControllerContract() {
        assertThat(spec.get("openapi").toString()).startsWith("3.1");
        assertThat(path("/api/v1/decisions")).containsKey("post");
        assertThat(path("/api/v1/decisions/{txnId}")).containsKey("get");
        assertThat(responses("/api/v1/decisions", "post").keySet())
                .containsExactlyInAnyOrder("200", "400", "409", "503");
        assertThat(responses("/api/v1/decisions/{txnId}", "get").keySet())
                .containsExactlyInAnyOrder("200", "404");
    }

    @SuppressWarnings("unchecked")
    @Test
    void documentedHeadersExist() {
        Map<String, Object> ok = responses("/api/v1/decisions", "post");
        Map<String, Object> headers = (Map<String, Object>) ((Map<String, Object>) ok.get("200")).get("headers");
        assertThat(headers).containsKeys("X-Decision-Id", "X-Dedup-Replay");
        Map<String, Object> shed = (Map<String, Object>) ok.get("503");
        assertThat((Map<String, Object>) shed.get("headers")).containsKey("Retry-After");
    }

    @Test
    void schemaFieldsEqualDomainRecordComponents() {
        assertThat(componentNames(Transaction.class))
                .containsExactlyInAnyOrderElementsOf(schemaPropertyNames("Transaction"));
        assertThat(componentNames(Decision.class))
                .containsExactlyInAnyOrderElementsOf(schemaPropertyNames("Decision"));
        assertThat(componentNames(RuleHit.class))
                .containsExactlyInAnyOrderElementsOf(schemaPropertyNames("RuleHit"));
    }

    @Test
    void outcomeEnumMatches() {
        assertThat(schema("Outcome").get("enum"))
                .isEqualTo(Arrays.stream(Outcome.values()).map(Enum::name).toList());
    }

    @Test
    void transactionRequiresOnlyValidatedFields() {
        assertThat(schema("Transaction").get("required"))
                .isEqualTo(List.of("txnId", "accountId"));
    }

    private static Set<String> componentNames(Class<?> recordType) {
        return Arrays.stream(recordType.getRecordComponents())
                .map(c -> c.getName())
                .collect(Collectors.toSet());
    }

    @SuppressWarnings("unchecked")
    private static Set<String> schemaPropertyNames(String name) {
        return ((Map<String, Object>) schema(name).get("properties")).keySet();
    }
}
