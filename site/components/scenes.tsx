import { Box, Flow, Floor, Label, Stack, at } from "./iso";

const Rows = ({ w, n, from = 14 }: { w: number; n: number; from?: number }) => (
  <g className="ink-lines">
    {Array.from({ length: n }, (_, i) => <path key={i} d={`M14 ${from + i * 13}H${w - 14 - ((i * 23) % 40)}`} />)}
  </g>
);

/** The system from left to right. Each part sits one step along +x and -y. */
export function SystemScene() {
  const s = 165;
  const place = (i: number): [number, number] => [i * s, -i * s];
  const [gen, kafka, flink, store] = [place(-1.5), place(-0.5), place(0.5), place(1.5)];
  const step = (a: [number, number], b: [number, number]): [number, number][] => [[a[0] + 56, a[1]], [b[0], a[1]], [b[0], b[1] + 56]];
  const [kx, ky] = at([kafka[0], kafka[1], 88]);
  const [, cy] = at([kafka[0], kafka[1], 196]);
  return (
    <svg className="iso" viewBox="-560 -304 1120 446" role="img" aria-label="An event generator writes to Kafka, which the StreamOps console reads. Flink and PostgreSQL come next and are planned.">
      <Flow points={step(gen, kafka)} />
      <Flow points={step(kafka, flink)} tone="ghost" />
      <Flow points={step(flink, store)} tone="ghost" />
      <Stack at={store} size={[104, 104, 16]} count={3} tone="ghost" />
      <Box at={flink} size={[104, 104, 62]} tone="ghost" />
      <Stack at={kafka} size={[112, 112, 16]} count={4} gap={8} accent={2} />
      <Box at={gen} size={[104, 104, 40]}><Rows w={104} n={6} from={20} /></Box>
      <Box at={[gen[0] - 18, gen[1] + 12, 58]} size={[26, 26, 26]} tone="cobalt" />
      <Box at={[gen[0] + 26, gen[1] - 22, 58]} size={[26, 26, 26]} />
      <path className="lift" d={`M${kx} ${ky}V${cy}`} />
      <Box at={[kafka[0], kafka[1], 196]} size={[196, 146, 10]}>
        <path className="rule" d="M0 26H196M52 26V146" />
        <path className="ink-lines" d="M12 13H40M12 44H40M12 58H34M12 72H40" />
        <path className="spark" d="M64 118 82 104 98 110 116 78 134 88 152 58 184 66" />
      </Box>
      <Label at={[gen[0], gen[1]]} dy={92} title="Event generator" note="Built" />
      <Label at={[kafka[0], kafka[1]]} dy={92} title="Kafka" note="Built" />
      <Label at={[flink[0], flink[1]]} dy={92} title="Flink pipelines" note="Planned" />
      <Label at={[store[0], store[1]]} dy={92} title="PostgreSQL" note="Planned" />
      <Label at={[kafka[0], kafka[1], 206]} dx={168} dy={-20} anchor="start" title="Console and API" note="Reads only, never joins a consumer group" />
    </svg>
  );
}

/** Two accounts with one outbound connection between them. */
export function ByocScene() {
  return (
    <svg className="iso" viewBox="-610 -280 1230 510" role="img" aria-label="Kafka, Flink, storage and an agent run in your cloud account. One outbound connection carries metadata to the hosted control plane.">
      <Floor at={[-130, 130]} size={[420, 420]} className="yours" />
      <Floor at={[245, -245]} size={[200, 200]} className="ours" />
      <Flow points={[[-192, 20], [-20, 20], [-20, 115]]} still />
      <Flow points={[[-240, 60], [-240, 220], [-150, 220]]} still />
      <Flow points={[[-100, 220], [-20, 220], [-20, 170]]} still />
      <Stack at={[-240, 20]} size={[96, 96, 14]} count={4} />
      <Flow points={[[20, 150], [245, 150], [245, -200]]} />
      <Box at={[-20, 150]} size={[70, 70, 34]} tone="cobalt" />
      <Box at={[-130, 235]} size={[86, 86, 46]} />
      <Stack at={[-270, 270]} size={[80, 80, 14]} count={3} />
      <Box at={[245, -245]} size={[104, 104, 22]} />
      <Box at={[245, -245, 40]} size={[104, 104, 10]}>
        <path className="rule" d="M0 20H104M30 20V104" /><path className="spark" d="M38 84 52 66 66 72 90 42" />
      </Box>
      <Label at={[-240, 20, 84]} dy={-58} title="Kafka" />
      <Label at={[-130, 235]} dy={72} title="Flink" />
      <Label at={[-270, 270, 63]} dy={-52} title="Storage" />
      <Label at={[-20, 150]} dx={-16} dy={58} title="Agent" note="Outbound only" />
      <Label at={[245, 40]} dx={18} dy={14} anchor="start" title="Metadata over TLS" note="Health, lag, names, specs" />
      <Label at={[245, -245, 60]} dy={-56} title="Hosted control plane" />
      <Label at={[-130, 130]} dx={-370} dy={176} anchor="start" title="Your cloud account" note="Events, keys and credentials stay here" />
    </svg>
  );
}

const built = ["Kafka", "Prometheus", "Model APIs"];
const planned = ["Kafka Connect", "S3", "OTLP, webhooks"];

/** Open protocols on both sides of one control plane. */
export function PortsScene() {
  return (
    <svg className="iso compact" viewBox="-505 -235 1030 480" role="img" aria-label="StreamOps connects through the Kafka protocol, Prometheus and model APIs today. Kafka Connect, S3, OTLP and webhooks are planned.">
      <Floor at={[0, 0]} size={[440, 440]} />
      {[-130, 0, 130].map((o) => <Flow key={o} points={[[-190, o], [-120, o], [-120, 0], [-60, 0]]} />)}
      {[-130, 0, 130].map((o) => <Flow key={o} points={[[60, 0], [120, 0], [120, o], [190, o]]} tone="ghost" />)}
      {[-130, 0, 130].map((o) => <Box key={o} at={[-190, o]} size={[58, 58, 20]} tone="cobalt" />)}
      <Box at={[0, 0]} size={[130, 130, 30]} />
      <Box at={[0, 0, 40]} size={[130, 130, 12]}>
        <path className="logo" d="M30 42H76M92 42H102M30 65H44M60 65H102M30 88H88" />
      </Box>
      {[-130, 0, 130].map((o) => <Box key={o} at={[190, o]} size={[58, 58, 20]} tone="ghost" />)}
      {built.map((name, i) => <Label key={name} at={[-190, i * 130 - 130, 20]} dx={-56} dy={-8} anchor="end" title={name} note="Built" />)}
      {planned.map((name, i) => <Label key={name} at={[190, i * 130 - 130]} dx={56} dy={16} anchor="start" title={name} note="Planned" />)}
    </svg>
  );
}
