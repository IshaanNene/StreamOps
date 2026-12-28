// Forwards API calls to the control plane, so the browser uses one origin. A
// route handler is used instead of a rewrite because rewrites fix the target
// address at build time and may buffer event streams.
export const dynamic = "force-dynamic";

const target = process.env.CONTROL_PLANE_URL ?? "http://localhost:8080";
const forwarded = ["accept", "content-type", "idempotency-key", "origin"];

async function forward(req: Request): Promise<Response> {
  const url = new URL(req.url);
  const headers = new Headers();
  for (const name of forwarded) {
    const value = req.headers.get(name);
    if (value) headers.set(name, value);
  }
  // The control plane checks the host the browser used, to stop DNS rebinding.
  headers.set("x-forwarded-host", req.headers.get("host") ?? "");
  try {
    const res = await fetch(target + url.pathname + url.search, {
      method: req.method,
      headers,
      body: req.method === "GET" ? undefined : await req.arrayBuffer(),
      signal: req.signal,
      cache: "no-store",
      redirect: "manual",
    });
    const out = new Headers();
    for (const name of ["content-type", "cache-control", "location", "x-accel-buffering"]) {
      const value = res.headers.get(name);
      if (value) out.set(name, value);
    }
    return new Response(res.body, { status: res.status, headers: out });
  } catch (cause) {
    if (req.signal.aborted) return new Response(null, { status: 499 });
    console.error("control plane unreachable", cause);
    return Response.json(
      { title: "The control plane is unavailable", status: 503, code: "upstream_unavailable", service: "control-plane" },
      { status: 503, headers: { "content-type": "application/problem+json" } },
    );
  }
}

export { forward as GET, forward as POST };
