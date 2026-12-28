package io.streamops.runner;

import com.networknt.schema.Error;
import com.networknt.schema.SchemaRegistry;
import com.networknt.schema.SpecificationVersion;
import java.util.List;
import tools.jackson.databind.JsonNode;

/** JSON Schema 2020-12. Never loads a schema from a file or the network. */
final class Schema {
    private static final SchemaRegistry REGISTRY = SchemaRegistry.withDefaultDialect(SpecificationVersion.DRAFT_2020_12);
    private final com.networknt.schema.Schema schema;

    Schema(JsonNode definition) {
        schema = REGISTRY.getSchema(definition);
        schema.initializeValidators();
    }

    void check(JsonNode event) throws EventException {
        List<Error> errors = schema.validate(event);
        if (!errors.isEmpty()) {
            Error first = errors.get(0);
            String at = first.getInstanceLocation().toString();
            throw new EventException("schema_violation", (at.isEmpty() ? "" : at + " ") + first.getMessage());
        }
    }
}
