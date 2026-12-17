# Actualización a Baileys 7.2.3

`package.json` fija `baileys` en `7.2.3`; el lockfile contiene esa misma versión
e integridad. La instalación cambió únicamente ese paquete. Se conservan
`baileys-voip` 0.1.2 y las credenciales de las sesiones existentes.

## Validación local

Comprobada con Node 22.23.3, conforme a `engines.node: 22.x`.
Las importaciones de `baileys`, `baileys-voip` y `node-datachannel` funcionan.

99 pruebas pasan en estos archivos:

```sh
node --test tests/baileysReceptionCompatibility.test.js tests/whatsappInboundPolicy.test.js tests/whatsappHistoryRecovery.test.js tests/whatsappCalls.test.js tests/whatsappIncomingCalls.test.js tests/whatsappPresence.test.js tests/whatsappAudioPresence.test.js tests/uploadedWhatsAppAudio.test.js tests/hybridConversation.test.js tests/metaAdRouting.test.js tests/messageTriggerRouter.test.js tests/manualConversation.test.js tests/sequenceTriggerGuards.test.js
```

Las nuevas pruebas usan el buffer de eventos y el codificador/decodificador
protobuf reales de la dependencia instalada. Verifican que:

- Una copia recuperada del teléfono conserva `requestId` y reemplaza su
  placeholder, sin volver a entregar ese placeholder después.
- Un mensaje recuperado antiguo entra en recuperación y uno nuevo en el flujo activo.
- Mezclar `append` y `notify` en un lote conserva el tipo de cada mensaje.
- Se interpretan las fechas Long y el contenido envuelto de Baileys.
- `messaging-history.set` conserva los mensajes originales y no emite un
  `notify` adicional por importar historial.

También pasan las pruebas existentes de deduplicación, recuperación persistida,
atribución publicitaria, secuencias, creación manual, audios, presencia y llamadas.
Estas son comprobaciones locales; no demuestran entrega real en producción.

## Comprobación pendiente en producción

Se necesita desplegar este backend en Render y comprobar allí `npm ls baileys`
para confirmar que ejecuta 7.2.3. La sesión debe conservarse; no es necesario
borrar credenciales ni forzar otro QR para esta actualización.

Después, desde un número de prueba:

1. Enviar un texto y una nota de voz al número conectado; comprobar ID, fecha,
   aparición y reproducción en el CRM.
2. Repetir con el teléfono principal apagado y encendido, comprobando los logs
   del servidor y que no aparezcan mensajes duplicados.
3. Comprobar una reconexión controlada y la llegada posterior de nuevos mensajes.
4. Verificar que los mensajes atrasados conservan su fecha y no disparan
   bienvenidas, y que los contactos manuales mantienen sus secuencias bloqueadas.

No se ha arrancado una sesión real, enviado mensajes de prueba ni desplegado
producción en esta validación. Las credenciales de Firebase de producción no
están montadas en este entorno y Render no está conectado a la sesión de trabajo.

Referencia de los cambios de recepción, reintentos y detección de conexiones
detenidas: https://baileys.wiki/release-notes/v7-2-3
