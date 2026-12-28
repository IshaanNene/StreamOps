export type ServerEvent = { event: string; data: string };

/** Splits a stream of text into server-sent events, however it was cut up. */
export function eventParser(): (chunk: string) => ServerEvent[] {
  let rest = "";
  return (chunk) => {
    const blocks = (rest + chunk).split("\n\n");
    rest = blocks.pop()!;
    return blocks.flatMap((block) => {
      let event = "message";
      const data: string[] = [];
      for (const line of block.split("\n")) {
        if (line.startsWith("event: ")) event = line.slice(7);
        else if (line.startsWith("data: ")) data.push(line.slice(6));
      }
      return data.length ? [{ event, data: data.join("\n") }] : []; // comments keep the connection alive
    });
  };
}
