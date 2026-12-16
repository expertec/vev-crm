# Atención personal y reactivación

Se corrigió el caso en que un cliente expresa que no le gusta la atención con IA y el agente interpreta ese mensaje como rechazo comercial.

- La preferencia por una persona conserva la clasificación y el brief. Pausa las respuestas automáticas sin enviar una despedida y deja una revisión pendiente con motivo `human_preference`.
- “Gracias” y los mensajes del propio negocio que dicen “detengo el seguimiento” no se toman como cancelación del cliente.
- Un rechazo inferido por el modelo sin evidencia explícita del cliente requiere revisión personal; no provoca una despedida ni un bloqueo definitivo de reactivación.
- Las solicitudes reales de no contacto siguen bloqueadas. Los documentos adjuntos no se usan para inferir órdenes de cancelación.
- Una respuesta del asesor posterior a la última consulta hace que el turno del chatbot quede en silencio. Una nueva consulta posterior del cliente permite continuar con normalidad cuando no existe preferencia por atención personal.

La vista previa reconoce el modo personal y devuelve `manualOnly` en lugar del HTTP 409 que recibía este caso. Al aplicarlo no envía mensajes, audios, cobros ni muestras y no reactiva las respuestas del bot: deja el contacto listo para que el asesor continúe desde el chat. También cancela secuencias pendientes y pone Sales Brain en modo copilot. Un rechazo de IA que ya está escrito en el historial se reconoce antes de llamar a modelos o transcribir audios.

V3 muestra “Atención personal” y “Continuar como asesor”. No se modificó V2 ni se contactó a clientes durante las pruebas. Las pruebas de regresión incluyen la secuencia de mensajes del caso reportado sin sus teléfonos ni enlaces privados.

Las preguntas o afirmaciones sobre la identidad del asistente (“¿eres IA?”, “esto es un bot”) dejan una revisión pendiente con motivo `ai_identity_question`, sin respuesta automática. V3 muestra un triángulo de alerta en la bandeja y un aviso en la conversación. Al persistir una respuesta nueva del asesor se resuelve esa revisión; el asistente continúa pausado. Las consultas generales sobre páginas hechas con IA no disparan este bloqueo. V3 conserva por separado la clasificación (`estado`, opcionalmente con `statusOptions.color`) y la etiqueta de etapa comercial, cuyo color original está en `funnelStages.color` o `lead.etapaColor`. La paleta de etapas se escucha en tiempo real y se comparte entre bandeja, encabezado y sidebar; no depende de abrir una ficha para cargar sus colores. Los fondos de las etiquetas usan ese color con texto de contraste legible.
