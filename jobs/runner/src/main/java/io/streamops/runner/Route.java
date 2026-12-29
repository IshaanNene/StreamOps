package io.streamops.runner;

import java.io.Serializable;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashSet;
import java.util.List;

/**
 * Decides which way a replayed event goes. It enters at the source like any other,
 * because it needs the steps before the one it failed at, but it only takes paths
 * through that step: the other branches had it already. The control plane's dry run
 * does the same, and both run spec/fixtures/replays.json.
 */
record Route(String node, HashSet<String> ahead) implements Serializable {
    /** The node itself and everything after it. */
    static Route of(Spec spec, String node) {
        HashSet<String> ahead = new HashSet<>(List.of(node));
        Deque<String> next = new ArrayDeque<>(ahead);
        while (!next.isEmpty()) {
            String at = next.pop();
            for (List<String> e : spec.edges()) {
                if (e.get(0).equals(at) && ahead.add(e.get(1))) next.push(e.get(1));
            }
        }
        return new Route(node, ahead);
    }

    boolean admits(Event e) {
        return e.replayId == null || e.passed || ahead.contains(e.replayNode);
    }

    /** What this node sends on, once it has processed the event. */
    Event after(Event e) {
        return node.equals(e.replayNode) && !e.passed ? e.pass() : e;
    }
}
