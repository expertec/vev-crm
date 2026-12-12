# Unidades de negocio

El CRM admite unidades con agente comercial, conocimiento, mensajes, oportunidades,
seguimientos y WhatsApp propios. La primera configuración incluye `web` (el flujo
existente de páginas web) y `venbo` (control de asistencia de Negocios Web MX).
Las configuraciones predeterminadas se leen sin escribir ni migrar contactos existentes.

## Operación

1. Entrar como administrador a **Unidades de negocio** (`/admin/business-units`).
2. Definir con Codex las funciones, precios, condiciones, preguntas frecuentes y
   acciones de Venbo. Su perfil vive en `services/businessUnitProfiles/venbo.js`.
   El contenido inicial solo afirma que Venbo es un sistema de asistencia ya desarrollado.
3. Consultar el comportamiento en el panel. Una unidad o su agente
   pueden pausarse independientemente. Las consultas se conservan para atención
   manual; después de reactivar, usar **Reanudar** en los contactos pendientes.
4. Usar el número principal o seleccionar WhatsApp propio y escanear el QR desde
   Dispositivos vinculados. No se vincula ningún número nuevo automáticamente.
5. En Chat, abrir el panel de control para seleccionar la unidad y el número de
   atención de un contacto. Esto conserva sus otras oportunidades.
6. Revisar las oportunidades y cambiar su etapa desde el panel del contacto o la
   administración de la unidad. Una venta de Venbo no marca como comprada la web.

Las instrucciones, conocimiento y mensajes de Venbo se administran desde el código.
Una configuración antigua guardada en el panel no sustituye el perfil actual; cada
cambio de perfil invalida las respuestas preparadas con reglas anteriores. Desde
el panel siguen disponibles la activación, las conexiones y los controles de contactos.

## Audios por unidad

En **Unidades de negocio → Venbo → Audios de Venbo** se puede grabar con micrófono,
subir un archivo, escucharlo, escribir su transcripción, activar/desactivar y eliminar.
Se reutiliza la misma interfaz de la biblioteca web y la conversión a OGG/Opus:
máximo 90 segundos y 8 MB. Los momentos disponibles son bienvenida, conocer la
empresa, explicar el sistema, beneficios, precios, demostración, confianza y seguimiento.

Las grabaciones de cada unidad viven en `BusinessUnits/<unidad>/audios` y en
`business-unit-audio/<unidad>/<momento>/`. El agente recibe solo sus grabaciones
activas y sus transcripciones. El audio sale por el canal de la oportunidad como
nota de voz, sin repetir su contenido por texto ni reenviar la misma grabación.
Si se desactiva, elimina o sustituye antes del envío, se usa la respuesta escrita.
Recordatorios, rechazos y atención humana conservan su respuesta por texto.

El número principal identifica unidades por frases configuradas, identificadores
de campaña/anuncio o selección explícita. Una consulta nueva sin contexto ofrece
un menú de servicios. Los contactos anteriores siguen por páginas web hasta elegir
otra unidad. Si varias reglas coinciden, se pregunta en lugar de activar dos agentes.

El número propio dirige directamente a su unidad. Los textos, imágenes, documentos,
videos y audios quedan en el historial central con unidad y canal identificados.
Los audios entrantes con archivo disponible usan la transcripción existente.
Los mensajes manuales del chat usan el canal guardado en la oportunidad y ceden
esa oportunidad al asesor. Los controles globales de atención humana se respetan.

Solo una unidad controla la automatización del número compartido para cada
contacto. Cambiar de unidad suspende los flujos web que podrían interferir; los
números dedicados conservan su destinatario y no dependen de la unidad seleccionada
en otra conversación. Las sesiones de clientes del portal siguen por su pipeline previo.

## Recordatorios

El agente reconoce peticiones de retomar otro día y usa las **10:00 a. m.** de la
zona horaria de la unidad si no se indicó hora. Si el día u horario es ambiguo,
pide aclaración. El recordatorio se guarda antes de confirmar al cliente.

Los recordatorios automáticos y manuales de cada unidad aparecen en el panel
existente de recordatorios. Se envían por el canal de su oportunidad. Una nueva
respuesta cancela el recordatorio anterior; reprogramar sustituye el pendiente.
Cancelar manualmente retira el trabajo pendiente de esa unidad. Un recordatorio
manual no activa nuevos seguimientos ni cambia una atención humana a automática.

## Datos y recuperación

- `BusinessUnits`: configuración, revisión y responsable de cada unidad.
- `BusinessUnitOpportunities`: documento por contacto y unidad; contiene etapa,
  hechos recopilados, memoria del agente, destinatario/canal y atención humana.
- `BusinessUnitDispatch`: buzón persistente entre la entrada de WhatsApp y el agente.
- `BusinessUnitInbound`: deduplicación de mensajes ya incorporados a la oportunidad.
- `BusinessUnitJobs`: cola de respuestas, seguimientos y recordatorios con revisión y lease.
- `sequenceQueue`: espejo de los recordatorios de unidad para la interfaz existente.
  Los registros con `source=business-unit` los entrega exclusivamente el agente de unidad.
- `leads` y su subcolección `messages`: contacto e historial central existentes, con
  `businessUnitIds`, `activeBusinessUnitId`, `sharedBusinessUnitId` y metadatos de canal.

Las sesiones dedicadas reutilizan `whatsappSessionManager.js`, con identificadores
`crm-unit-<unidad>` dentro del volumen persistente `WA_SESSIONS_ROOT`. Se restauran
al iniciar. El cron recupera el buzón y la cola cada minuto; las respuestas nuevas
también despiertan al agente después de agrupar los mensajes brevemente.

Un cambio de contexto, intervención humana o configuración invalida respuestas
obsoletas antes de enviarlas. Una desconexión confirmada de WhatsApp espera y
reintenta. Un envío cuyo resultado es incierto pasa a revisión y no se repite solo:
el asesor debe comprobar el historial antes de reanudar.

El archivado también protege clientes ganados, demostraciones, propuestas y trabajos
pendientes de otras unidades. Los filtros consideran los contactos sin etiquetas de
unidad como páginas web para conservar la operación anterior.

La tabla administrativa muestra hasta 200 oportunidades vinculadas e indica cuando
hay más. Los conteos corresponden a las filas consultadas. Un contacto se puede
consultar individualmente desde Chat, con comprobación de permisos en el servidor.

## Alcance de Venbo

Esta integración cubre la operación comercial dentro del CRM. No modifica el
sistema de asistencia ni inventa una API de Venbo. Altas, pruebas, suscripciones,
renovaciones o consulta de asistencias requieren una integración posterior con
los endpoints reales y la autenticación que proporcione ese sistema.

## Validación local

```sh
node --test tests/businessUnits.test.js tests/hybridConversation.test.js \
  tests/conversationReminders.test.js tests/sampleConversationAgent.test.js \
  tests/closingAgent.test.js tests/sampleWelcomeRecovery.test.js \
  tests/sequenceTriggerGuards.test.js tests/leadArchive.test.js
```

En `frontend-next-v2`, ejecutar `npm run build`. La vinculación por QR, el envío
real por cada número y las respuestas del proveedor de IA requieren validación
con las cuentas de producción; las pruebas locales usan transportes y modelos simulados.
