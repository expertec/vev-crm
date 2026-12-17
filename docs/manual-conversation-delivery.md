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
