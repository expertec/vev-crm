# Destinatario y entrega del primer mensaje manual

Crear el contacto no envía mensajes. Para los contactos manuales del número
principal, la resolución del primer destino consulta `onWhatsApp` con las
variantes internacional y antigua de México. Se utiliza el JID registrado
devuelto por WhatsApp, en lugar de asumir que corresponde al prefijo `521`.
La verificación queda guardada por teléfono y destino; cambiar el teléfono
obliga a verificarlo otra vez. Una consulta que falla o queda sin respuesta
bloquea el envío con un error, sin sustituirla por un destino supuesto.

Esto se aplica también a contactos anteriores con la etiqueta `CreadoManual`,
aunque un eco del teléfono haya cambiado su campo `source` a `WhatsApp`.
La comparación entre un ID `52…` y un teléfono `521…` no basta, por sí sola,
para determinar si un envío anterior se dirigió mal.

Los mensajes salientes guardados por el persister de la sesión principal
registran un índice persistido por ID de WhatsApp. Los eventos `messages.update`
y `message-receipt.update` actualizan el mismo documento con los estados reales:

- `submitted`: envío registrado, sin confirmación de entrega.
- `pending` / `sent`: pendiente o enviado al servidor, todavía sin entrega confirmada.
- `delivered`, `read`, `played`: acuse de entrega, lectura o reproducción.
- `failed`: error explícito de envío.

Se conservan los acuses que llegan antes de persistir el mensaje y se puede
resolver el documento después de reiniciar el proceso. Los estados tardíos
no hacen retroceder una lectura o reproducción confirmadas. Los recibos sin
fechas válidas no se interpretan como entrega.

Next v2 muestra estos estados en textos y audios. Un mensaje antiguo sin acuses
guardados se muestra como «Entrega sin confirmar»; no se infiere entrega a
partir de su burbuja ni se atribuye un estado retroactivo. El índice se crea
para los mensajes que se guarden con esta versión; no reconstruye acuses antiguos.
Las sesiones dedicadas de unidades conservan su transporte actual y quedan
fuera de esta verificación y seguimiento de la sesión principal.

No se reenviaron mensajes a clientes ni se revisaron logs privados de producción.
La captura del audio de las 16:57 no permite confirmar si el destinatario lo
recibió o si falló la sincronización con el teléfono principal. Para determinarlo
se necesita su ID de WhatsApp y los acuses/logs del servidor, o comprobarlo con
el destinatario. El error de archivo ausente es independiente del acuse de entrega.

Validación local con Node 22: `tests/whatsappRecipient.test.js`,
`tests/whatsappDelivery.test.js` y las regresiones de creación manual,
persistencia de conversación, audios y recepción.


## Activación explícita de contactos manuales

Crear un contacto conserva `stopSequences: true` y el asistente apagado; ahora
registra también `manualAutomationPending: true` para distinguir esa pausa inicial.
Los botones «Activar y continuar ahora» e «Iniciar con bienvenida» pueden liberar
esa pausa al activar el asistente. La liberación y activación se guardan en la
misma transacción, después de preparar y validar la continuación. Si la
preparación falla, el contacto conserva su pausa inicial.

También se admiten los contactos manuales existentes con `source: manual` o
etiqueta `CreadoManual`, sin versión, modo ni reactivación previa del asistente.
No hace falta una migración. Al liberar la pausa se guarda
`manualAutomationPending: false`; un bloqueo posterior no se confunde con la
creación inicial. La operación conserva los mensajes, datos y contexto del
contacto y cancela las secuencias antes de enviar la continuación.

Esta excepción solo se aplica a la activación explícita desde esos botones.
Las reactivaciones masivas conservan sus filtros. No libera solicitudes de no
contacto, archivo, atención humana, estados comerciales cerrados, otra unidad
ni restricciones de acceso. El historial se revisa antes del envío. Los errores
ahora indican qué marca impide activar.

Cambio exclusivo del backend; Next v2 usa los botones existentes. Validación
local: creación manual, reactivación con historial, bienvenida sin historial,
deduplicación, permisos y cambios a atención humana durante la preparación.
No se desplegó ni se enviaron mensajes reales desde esta sesión.
