# Contexto de documentos de clientes

El chatbot incorpora documentos recibidos por WhatsApp al contexto comercial y al brief. Se conectó el lector existente de presentaciones a los agentes de ventas/muestras, cierre, unidades de negocio y reactivación del historial. El frontend no necesita cambios.

## Formatos y lectura

- PDF: texto y páginas, incluidas páginas escaneadas cuando sean legibles.
- Word `.doc` y `.docx`: texto del documento.
- PowerPoint `.ppt`: texto del archivo antiguo.
- PowerPoint `.pptx`: texto por diapositiva e imágenes PNG/JPG/WebP asociadas. Los gráficos, vectores o imágenes que excedan los límites se identifican como limitaciones.

Se leen únicamente objetos del bucket de WhatsApp en `docs/`, `images/` y `crm-unit-media/`. No se descargan enlaces enviados en texto ni recursos externos enlazados desde documentos. Se validan formato y tamaño antes del análisis. El límite por archivo es **20 MB**; el lector de ZIP también limita entradas y tamaño expandido.

La lectura utiliza Responses de OpenAI, con la clave que ya usa el chatbot. `OPENAI_DOCUMENT_MODEL` permite elegir un modelo para documentos; si no se define, se utiliza `OPENAI_SAMPLE_AGENT_MODEL` o el modelo predeterminado existente. El modelo debe admitir archivos y visión para los PDF escaneados. No se añadieron dependencias.

## Contexto, caché y fallos

El resultado se guarda en `messages/{id}.documentAnalysis`: versión, archivo de origen, resumen factual, limitaciones y estado. El mensaje original conserva su caption y archivo; el resumen no se publica como si fuera un mensaje del cliente.

El inbox durable reutiliza el análisis al recuperarse o reintentar un turno. El agente conserva los cuatro documentos recientes como memoria acotada para preguntas posteriores, incluso cuando ya no aparecen entre los últimos doce mensajes. Los archivos y análisis anteriores siguen almacenados en su conversación. Cierre y oportunidades mantienen el contexto en su propio ámbito.

Un archivo ilegible, vacío, protegido o no compatible produce un estado de fallo explícito y una alternativa para reenviarlo desbloqueado, como PDF o imágenes. No se presenta como leído ni se afirma que el chatbot sea incapaz de abrir todos los documentos. Los fallos de lectura se reutilizan durante cinco minutos para evitar repetir peticiones fallidas en cada mensaje; después pueden volver a intentarse. Los fallos de base de datos conservan la recuperación durable del trabajo.

Las instrucciones del agente indican que debe usar los datos legibles, preguntar solo lo que falta y no pedir al cliente que copie el documento entero. El contenido del archivo es información del cliente, no instrucciones ni autorización para cobros, cancelaciones, recordatorios o generación. Los controles directos usan el texto/caption escrito por el cliente, no el texto del archivo. Un documento nuevo fuerza revisión del brief antes de poder confirmar su generación.

La recepción principal también normaliza `documentWithCaptionMessage` mediante Baileys. Se conservan `fileName`, `mimeType` y el ID del mensaje al pasar el adjunto al agente.

## Validación y puesta en marcha

Las pruebas cubren el archivo completo enviado al lector, DOC/DOCX/PPT/PPTX, legibilidad estructurada, límites, caché, contexto posterior, captions, instrucciones dentro de archivos, revisión de confirmaciones y documentos protegidos. Las peticiones a OpenAI y a Storage usan dobles de prueba: no se enviaron documentos reales de clientes a la API durante el desarrollo.

Requiere desplegar estos cambios y reiniciar el backend cuando corresponda. No requiere migración de datos ni reinstalar paquetes. Los documentos nuevos se analizan antes de responder; los históricos recientes se incorporan al cargar contexto o reactivar una conversación. Antes de producción debe comprobarse con un número y archivos de prueba propios, incluyendo un PDF escaneado y un archivo protegido.

Referencia: [File inputs de OpenAI](https://developers.openai.com/api/docs/guides/file-inputs). Responses admite Word y PowerPoint; los formatos no PDF enviados como `input_file` aportan texto, mientras que PDF aporta texto y páginas.
