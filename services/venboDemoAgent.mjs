import { createHash } from "node:crypto";
/** CRM adapter: no WhatsApp transport, timers, credentials in replies or production-account privileges. */
export function createVenboDemoInterpreter({
  fallback,
  fetchImpl = fetch,
  env = process.env,
}) {
  if (typeof fallback !== "function")
    throw new Error("Se requiere el intérprete de respaldo.");
  return async function interpret(input) {
    if (input.unit?.id !== "venbo" || !env.VENBO_API_BASE || !env.VENBO_API_KEY)
      return fallback(input);
    const base = new URL(env.VENBO_API_BASE);
    if (
      base.protocol !== "https:" &&
      !["localhost", "127.0.0.1"].includes(base.hostname)
    )
      throw new Error("La integración de Venbo requiere HTTPS.");
    const opportunity = input.opportunity || {},
      messages = input.messages || [];
    if (messages.some(m => /(?:hablar|atenci[oó]n|contactar|pasame|pásame).*(?:asesor|humano|persona)|(?:quiero|necesito).*(?:asesor|humano)/i.test(String(m.text || ""))))
      return { action: "handoff", stage: opportunity.stage || "qualifying", reply: "De acuerdo, un asesor continuará contigo.", audioMoment: "none", facts: opportunity.facts || {} };
    if (!opportunity.leadId || !messages.length)
      throw new Error(
        "No hay un mensaje de lead para preparar la demo de Venbo.",
      );
    if (messages.some((m) => !m.text && m.mediaType))
      return {
        action: "handoff",
        stage: opportunity.stage || "qualifying",
        reply: "Reviso tu mensaje para preparar correctamente la demo.",
        audioMoment: "none",
        facts: opportunity.facts || {},
      };
    // Stable CRM message IDs keep worker retries from advancing the questionnaire twice.
    if (messages.some((m) => !m.id))
      throw new Error(
        "El CRM debe conservar los IDs de los mensajes de Venbo.",
      );
    const messageId = createHash("sha256")
      .update(JSON.stringify(messages.map((m) => m.id)))
      .digest("hex");
    const response = await fetchImpl(
      new URL("/api/integrations/venbo/interviews", base),
      {
        method: "POST",
        headers: {
          Authorization: "Bearer " + env.VENBO_API_KEY,
          "Content-Type": "application/json",
        },
        body: JSON.stringify({
          leadId: opportunity.leadId,
          messageId,
          message: messages
            .map((m) => String(m.text || ""))
            .join("\n")
            .slice(0, 1200),
        }),
        signal: AbortSignal.timeout(20000),
      },
    );
    if (!response.ok)
      throw new Error(
        `La integración de demos Venbo no respondió correctamente (${response.status}).`,
      );
    const data = await response.json();
    if (
      !data.reply ||
      !["collecting", "confirming", "generated", "canceled"].includes(
        data.state,
      )
    )
      throw new Error("Respuesta de Venbo no válida.");
    return {
      action: data.state === "canceled" ? "stop" : "answer",
      stage: data.state === "generated" ? "demo" : "qualifying",
      reply: data.reply,
      audioMoment: "none",
      facts: {
        ...opportunity.facts,
        company: data.profile?.businessName || opportunity.facts?.company || "",
        teamSize: data.profile?.employeeCount
          ? String(data.profile.employeeCount)
          : opportunity.facts?.teamSize || "",
        need: data.profile?.industry || opportunity.facts?.need || "",
      },
    };
  };
}
