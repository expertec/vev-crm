# Web Sales Funnel

## Auditoria de arquitectura reutilizada

- Leads y mensajes: `server/whatsappService.js` crea/actualiza leads, guarda mensajes y detecta Meta Ads/CTWA.
- Sales Brain: `server/services/salesBrain/*` mantiene analisis, score, `conversationObjective`, `nextBestAction`, `salesContext`, `commercialProgress` y eventos `salesBrainEvents`.
- Routing y cola: `server/services/salesQueue/*` calcula señales, prioridad, `routing`, `queue` y Modo Ventas.
- Secuencias: `server/queue.js` programa `secuenciasActivas`, procesa pasos, pausa/cancela y evita duplicados por trigger.
- Scheduler de muestras: `server/scheduler.js` genera schemas para `Negocios` en `Sin procesar` y envia la muestra por WhatsApp.
- Formulario de muestra: `frontend-next-v2/src/app/muestra/[phone]/page.jsx` y endpoints `/api/web/sample-access/:phone`, `/api/web/sample-submit`.
- Envio de formulario/muestra desde CRM: `/api/crm/lead-business/send-sample-link`.
- Tracking existente de apertura: `/api/track/link-open`.
- Etapas/estados/tags: se preservan campos legacy como `etapa`, `estado`, `etiquetas`, `sampleFlow`, `sampleSubmittedAt`, `webLinkSentAt`, `linkOpenedAt`.
- Pagos/ventas: ventas se registran en `salesQueue.registerAgentOutcome` y rutas de suscripcion/pagos existentes; el funnel web no reemplaza esas rutas.

## Nueva estructura

La nueva capa vive en `server/services/webSales`.

`webSales` es un estado interno por lead para el producto Web. No reemplaza Kanban, Sales Brain ni secuencias.

```js
webSales: {
  stage: "sample_form_sent",
  updatedAt: timestamp,
  nextConversionGoal: "get_sample_form_completed",
  productInterest: "web",
  experiment: { id: "web_funnel_v2", variant: "A" },
  sample: {
    offeredAt,
    formSentAt,
    formOpenedAt,
    formStartedAt,
    formLastStep,
    formCompletedAt,
    generatedAt,
    sentAt,
    firstOpenedAt,
    lastOpenedAt,
    openCount,
    feedbackReceivedAt
  },
  closing: {
    startedAt,
    paymentOfferedAt,
    paymentLinkSentAt,
    paymentLinkOpenedAt,
    depositPaidAt,
    paidAt
  }
}
```

Tambien se deriva `nextConversionGoal` en el lead para lectura rapida.

## Eventos

Eventos auditables por lead:

```text
leads/{leadId}/webSalesEvents/{eventId}
```

Campos:

```js
{
  type,
  timestamp,
  source,
  metadata,
  ignored,
  ignoredReason,
  stageBefore,
  stageAfter,
  nextConversionGoal,
  createdAt
}
```

Eventos integrados:

- `sample_form_sent`: `/api/crm/lead-business/send-sample-link`
- `sample_form_opened`: `/api/web/sample-access/:phone`
- `sample_form_started`: `/api/web/funnel-event` desde el wizard
- `sample_form_completed`: `/api/web/sample-submit` y `/api/web/after-form`
- `sample_generated`: `generateSiteSchemas`
- `sample_sent`: `enviarSitioWebPorWhatsApp` y `/api/web/sample-sent`
- `sample_opened`: `/api/track/link-open`

## Idempotencia

- Eventos unicos usan ID deterministico por tipo/idempotencyKey.
- `sample_opened` es repetible e incrementa `openCount`.
- `firstOpenedAt` no se sobrescribe.
- `lastOpenedAt` si se actualiza.
- Eventos de apertura con user-agent de bots/previews/headless se guardan como `ignored` y no incrementan contador.
- Cambios de estado y contador se hacen en transaccion Firestore.

## Integracion con Sales Brain y cola

- Nuevas intenciones/señales web se agregaron al catalogo de Sales Brain.
- Score suma bonuses unicos/capados por hitos del funnel.
- Routing reconoce `sample_engagement`.
- Modo Ventas muestra etapa Web, objetivo actual y razon resumida dentro del panel Sales Brain.

## Indices Firestore

No se agregaron consultas nuevas que requieran indices compuestos. La implementacion usa document reads por lead y subcoleccion de eventos por documento.

## Atención híbrida en ventas web y recopilación de muestra

Los mensajes nuevos guardan `origin`: `advisor` para envíos manuales desde el CRM o WhatsApp, `automation` para envíos programáticos, y `customer` para entradas del cliente. Los ecos de WhatsApp conservan el origen existente. El historial antiguo sigue usando la comparación con el historial del asistente como aproximación; un mensaje externo antiguo no acredita por sí solo autoría humana.

El contexto reciente conserva orden, identificador, fecha y transcripciones de audios del negocio. El agente evalúa `resumeShouldReply` también en turnos normales: puede guardar silencio si la intervención manual ya atendió la duda, o complementar únicamente lo pendiente respetando las condiciones explicadas para ese contacto. El silencio no desactiva el agente ni genera pagos, muestras, paquetes o audios. Un audio manual posterior a la consulta que no pudo transcribirse se deja sin respuesta automática hasta una nueva entrada.

La persistencia de una intervención manual incrementa `sampleAgent.inboxRevision` atómicamente y registra `lastAdvisorAt`. El procesador vuelve a esperar el intervalo de agrupación, invalida decisiones guardadas de revisiones anteriores y comprueba vigencia antes de enviar. Esto descarta respuestas todavía pendientes; un envío que WhatsApp ya recibió no puede retirarse con este control. Las pausas explícitas y los bloqueos de atención humana se siguen respetando. La coordinación cubre el agente de ventas web y el brief; el módulo de cierre posterior a la muestra conserva sus reglas de pausa por intervención manual.

Validación: `node --test tests/sampleConversationAgent.test.js tests/hybridConversation.test.js tests/websiteSalesConversation.test.js`. Incluye intervención durante una extracción, silencio sin efectos de pago/generación, nueva pregunta posterior, audio manual sin transcripción, comparación de planes y deduplicación de ecos.

Al reactivar desde «Activar y continuar ahora», el contexto incluye también las intervenciones manuales y hasta ocho audios recientes del negocio, transcritos y guardados para reutilizarlos. Si la conversación vigente contiene una invitación a preparar la muestra y la aceptación posterior del cliente, ventas verifica ese consentimiento y pasa a `sample_brief` con `sales.sampleAccepted=true`. Conserva datos e imágenes, pide solo lo pendiente y evita repetir la oferta. La aceptación de la invitación no confirma por sí sola el brief completo: ese primer paso de reactivación muestra el resumen antes de generar. No recupera una aceptación obsoleta ante otra campaña, una retractación o un sí referido a otra pregunta. Las pruebas de este recorrido están en `tests/sampleAgentReactivation.test.js`.
