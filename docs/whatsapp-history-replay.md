# Protección contra respuestas durante sincronización de WhatsApp

El flujo anterior aceptaba `append`/`prepend` de hasta 24 horas, aceptaba
`notify` de cualquier antigüedad y podía inferir una campaña publicitaria
solo porque el remitente usaba `@lid`. Incluso los mensajes propios con ese
formato podían programar secuencias. Esto permitía crear leads y enviar
bienvenidas al recibir mensajes atrasados del teléfono principal.

Los dos flujos de WhatsApp separan recepción y automatización. Solo un
`notify` con ID y fecha válida de los últimos 15 minutos entra al flujo
activo. `append`/`prepend`, los eventos `messaging-history.set` y los
`notify` atrasados o sin fecha se guardan por una ruta de recuperación
sin comandos, respuestas, secuencias o asistentes. El límite es configurable
con `WA_LIVE_MESSAGE_MAX_AGE_MS` (positivo; cero o inválido conserva 15 minutos).
Superar ese límite no descarta el mensaje: cambia la ruta de procesamiento.

La recuperación conserva fecha original y fecha de recepción por separado.
Los mensajes sin fecha lo indican explícitamente. En la sesión compartida,
los entrantes que podrían necesitar atención llevan `WhatsAppRecuperado` y
`whatsappRecoveryNeedsReview`; los ecos propios no crean contactos nuevos.
Un mensaje antiguo no reemplaza la vista previa de otro más reciente ni
cambia la etapa, el estado archivado o la configuración de asistentes.
Los placeholders pueden completarse cuando llega el mensaje descifrado.
La transacción de recuperación deduplica por ID incluso entre llamadas simultáneas.

Los adjuntos históricos de la sesión compartida conservan su tipo y metadatos
con `mediaPending`, sin descargar automáticamente todos los archivos del teléfono.
Su descarga posterior y una bandeja específica para revisión quedan pendientes.
Las marcas de revisión son conservadoras: no certifican que nadie haya respondido
si la respuesta no está registrada en el CRM.

`@lid` ya no implica origen publicitario. Se conserva la detección explícita
del anuncio y el contexto publicitario guardado en el contacto. Se elimina
la programación automática por ecos `fromMe@lid`.

La sesión compartida consulta el ID en el historial del lead canónico antes
de modificarlo o ejecutar automatizaciones. Esto complementa la deduplicación
en memoria, que se pierde al reiniciar. El flujo por negocio guarda mensaje y
lead en la misma transacción y no vuelve a responder a un ID ya guardado.
La comprobación compartida no constituye una garantía de entrega exactamente
una vez entre varias réplicas concurrentes.

Validación: `node --test tests/whatsappHistoryRecovery.test.js tests/whatsappInboundPolicy.test.js tests/metaAdRouting.test.js tests/messageTriggerRouter.test.js tests/hybridConversation.test.js`.
No envía mensajes reales ni modifica producción.

Para confirmar el incidente del 16 de diciembre se requieren los logs de
producción alrededor de las 12:45, incluyendo tipo de evento, ID, fecha original,
`fromMe` y motivo de atribución (`lid_notify_fallback`/`lid_append_fallback`).
La coincidencia de las capturas con estas rutas es una hipótesis sustentada
por el código, no una confirmación de qué eventos llegaron ese día.

Referencia: https://baileys.wiki/concepts/events

## Prevención de interrupciones de recepción

Esta corrección actúa cuando WhatsApp entrega los mensajes al servidor; no puede
recuperar mensajes que el proveedor todavía no haya entregado. No se ha desplegado
ni se han inspeccionado logs de producción.

Antes de dar por resuelto el incidente se necesita una prueba real desde otro
número, con el teléfono principal apagado y encendido, comprobando mensaje original,
registro en CRM y respuesta. También debe probarse una reconexión sin duplicados.

Quedan por implementar alertas externas de desconexión y fallas de procesamiento,
una cola persistente de reintentos y una prueba periódica de recepción de extremo
a extremo. La falta de tráfico por sí sola no prueba una falla: el estado del
socket tampoco garantiza recepción. La comparación con Meta requiere alinear
la métrica, atribución y periodo; no equiparar mensajes con contactos únicos.

Como cambio de transporte, evaluar WhatsApp Business Platform Cloud API y webhooks
oficiales, manteniendo deduplicación, almacenamiento antes del procesamiento y
alertas. La migración necesita revisar compatibilidad del número, funciones y
costos. Referencia: https://developers.facebook.com/documentation/business-messaging/whatsapp/about-the-platform
