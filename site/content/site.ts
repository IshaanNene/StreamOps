export const repo = "https://github.com/IshaanNene/StreamOps";

export type Stage = "built" | "untested" | "planned";
export const stageText: Record<Stage, string> = {
  built: "Built",
  untested: "Same protocol, untested",
  planned: "Planned",
};
