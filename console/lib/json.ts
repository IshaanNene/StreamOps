/**
 * Indents JSON without changing any value. JSON.parse followed by
 * JSON.stringify would round large integers and rewrite numbers, which must
 * not happen in a tool for looking at raw events. Returns null if invalid.
 */
export function indentJson(text: string): string | null {
  try {
    JSON.parse(text);
  } catch {
    return null;
  }
  let out = "";
  let depth = 0;
  let inString = false;
  const line = () => "\n" + "  ".repeat(depth);
  for (let i = 0; i < text.length; i++) {
    const c = text[i]!;
    if (inString) {
      out += c;
      if (c === "\\") out += text[++i];
      else if (c === '"') inString = false;
    } else if (c === '"') {
      inString = true;
      out += c;
    } else if (c === "{" || c === "[") {
      let next = i + 1;
      while (/\s/.test(text[next]!)) next++;
      if (text[next] === "}" || text[next] === "]") {
        out += c + text[next];
        i = next;
      } else {
        depth++;
        out += c + line();
      }
    } else if (c === "}" || c === "]") {
      depth--;
      out += line() + c;
    } else if (c === ",") {
      out += c + line();
    } else if (c === ":") {
      out += ": ";
    } else if (!/\s/.test(c)) {
      out += c;
    }
  }
  return out;
}

/** True for text that sets out to be a JSON object or array but does not parse. */
export function looksBroken(text: string): boolean {
  return /^\s*[{[]/.test(text) && indentJson(text) === null;
}
