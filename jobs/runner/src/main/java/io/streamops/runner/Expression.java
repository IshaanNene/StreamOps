package io.streamops.runner;

import com.google.common.primitives.UnsignedLong;
import dev.cel.common.CelAbstractSyntaxTree;
import dev.cel.common.CelOptions;
import dev.cel.common.CelValidationException;
import dev.cel.common.types.CelType;
import dev.cel.common.types.SimpleType;
import dev.cel.common.types.TypeType;
import dev.cel.common.values.NullValue;
import dev.cel.compiler.CelCompiler;
import dev.cel.compiler.CelCompilerFactory;
import dev.cel.parser.CelStandardMacro;
import dev.cel.runtime.CelEvaluationException;
import dev.cel.runtime.CelRuntime;
import dev.cel.runtime.CelRuntimeFactory;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/** A CEL expression over {@code event}. Must agree with internal/pipeline/expression.go in the control plane. */
final class Expression {
    private static final CelOptions OPTIONS = CelOptions.current().enableHeterogeneousNumericComparisons(true).build();
    private static final CelCompiler COMPILER = CelCompilerFactory.standardCelCompilerBuilder()
            .setOptions(OPTIONS).setStandardMacros(CelStandardMacro.STANDARD_MACROS).addVar("event", SimpleType.DYN).build();
    private static final CelRuntime RUNTIME = CelRuntimeFactory.standardCelRuntimeBuilder().setOptions(OPTIONS).build();
    /** JSON cannot hold these, and the two languages would print them differently. */
    private static final Set<CelType> NOT_JSON = Set.of(SimpleType.TIMESTAMP, SimpleType.DURATION, SimpleType.BYTES);

    private final CelRuntime.Program program;

    Expression(String source) {
        try {
            CelAbstractSyntaxTree ast = COMPILER.compile(source).getAst();
            if (NOT_JSON.contains(ast.getResultType()) || ast.getResultType() instanceof TypeType) {
                throw new IllegalArgumentException("The result is a " + ast.getResultType().name() + ", which JSON cannot hold. Convert it with string().");
            }
            program = RUNTIME.createProgram(ast);
        } catch (CelValidationException | CelEvaluationException e) {
            throw new IllegalArgumentException(e.getMessage(), e);
        }
    }

    Object eval(Object event) throws EventException {
        try {
            return toJson(program.eval(Map.of("event", event)));
        } catch (CelEvaluationException e) {
            throw new EventException("expression_error", e.getMessage());
        }
    }

    private static Object toJson(Object v) throws EventException {
        if (v == null || v instanceof NullValue || v == com.google.protobuf.NullValue.NULL_VALUE) return null;
        if (v instanceof String || v instanceof Boolean || v instanceof Long) return v;
        if (v instanceof Double d) {
            if (d.isNaN() || d.isInfinite()) throw new EventException("expression_result", "The result is " + d + ", which JSON cannot hold.");
            return d;
        }
        if (v instanceof UnsignedLong u) {
            if (u.bigIntegerValue().bitLength() > 63) throw new EventException("expression_result", "The result is too large: " + u);
            return u.longValue();
        }
        if (v instanceof List<?> list) {
            List<Object> out = new ArrayList<>(list.size());
            for (Object item : list) out.add(toJson(item));
            return out;
        }
        if (v instanceof Map<?, ?> map) {
            Map<String, Object> out = new LinkedHashMap<>();
            for (Map.Entry<?, ?> e : map.entrySet()) {
                if (!(e.getKey() instanceof String key)) throw new EventException("expression_result", "An object key must be text, not " + e.getKey() + ".");
                out.put(key, toJson(e.getValue()));
            }
            return out;
        }
        throw new EventException("expression_result", "The result contains a " + v.getClass().getSimpleName() + ", which JSON cannot hold.");
    }
}
