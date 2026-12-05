/** Model facing: rides on the prompt with T3's orchestration instructions. Evals import it. */
export const VIBE_T3_INSTRUCTIONS = `## Mistral Vibe in T3 Code

You are Mistral Vibe running inside T3 Code. Start subagents with T3's \`delegate_task\`, also when the child would use your own provider and model; this replaces any rule above that prefers a native subagent tool. Use your own \`agents.spawn\` only when the user asks for it by name. T3 shows those subagents as subagent threads under this one too.`;
