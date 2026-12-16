# Llamadas de WhatsApp en Next v2

El chat de Next v2 incluye un botón para llamar al contacto seleccionado.
El panel permite iniciar una llamada de voz, silenciar el micrófono y colgar.
Incluye tonos locales de marcación, espera, conexión y finalización, con un
control separado para silenciar esos tonos. Los sonidos no entran al flujo
de audio enviado al cliente. El cronómetro empieza al recibir el estado
`connecting` (respuesta confirmada), continúa durante `active` y conserva la
duración final; el tiempo de espera se muestra por separado.
Los resultados distinguen no contestó, ocupado, rechazo, cancelación y errores
de conexión. Un final sin causa conocida se muestra como «terminó sin conectar»,
sin afirmar que el cliente rechazó o ignoró la llamada.
El proveedor de llamadas vive en la raíz autenticada y permanece montado al
navegar entre secciones de administración y la vista `/movil`.

Un aviso global muestra llamadas entrantes y permite abrir el panel para
contestar o rechazarlas. El botón «Llamadas» del menú lateral muestra las perdidas
nuevas, un historial reciente y accesos para abrir el chat o devolver la llamada.
En `/movil` se encuentra en los encabezados de conversaciones y del chat;
no se superpone a los controles del compositor.
«Activar sonido y notificaciones» habilita el sonido y solicita el permiso del
navegador mediante una acción explícita. Las notificaciones del sistema, cuando
el navegador las permite, usan el service worker de la PWA y abren el historial.
No se implementó push para recibir avisos con el navegador cerrado; los avisos
en vivo requieren mantener el CRM abierto y su conexión activa.

El backend inicia el administrador VoIP sin esperar a que alguien abra el
frontend y revisa los cambios de socket cada dos segundos. Guarda eventos de
llamadas entrantes en `whatsappCallHistory`, usando un hash del identificador
de WhatsApp como ID de documento. Los estados distinguen perdidas, rechazadas,
atendidas en el CRM y atendidas/rechazadas en otro dispositivo. Al reiniciar,
reconcilia registros que quedaron sonando durante más de dos minutos.
Solo puede registrar eventos que efectivamente reciba WhatsApp en el servidor;
no reconstruye llamadas anteriores a esta integración ni garantiza recepción
mientras el servidor o su sesión estén desconectados.

`GET /api/whatsapp/calls/history` devuelve hasta 100 eventos recientes,
filtrados según los permisos actuales del asesor. Los administradores ven
también llamadas de números que no se han vinculado a un lead. Los eventos en
vivo usan el WebSocket autenticado `/api/whatsapp/calls/stream`; el token viaja
en el primer mensaje y no en la URL. La aceptación revalida el acceso al lead.
Solo un operador puede utilizar el puente de audio a la vez por proceso.

El marcado de avisos vistos se guarda por usuario en este navegador. No se
sincroniza entre equipos. El historial sí permanece en Firestore.

## Configuración y alcance

- Desplegar juntos el backend actualizado y `frontend-next-v2`.
- Mantener `WA_CALLS_ENABLED` distinto de `false` y una sesión de WhatsApp activa.
- El servidor necesita `baileys-voip` y el módulo nativo `node-datachannel`
  (ya están declarados en dependencias).
- El proxy debe permitir upgrades WebSocket en `/api/whatsapp/calls/stream`.
- El navegador necesita HTTPS o localhost y permiso de micrófono.
- Se admite audio de llamadas individuales del número principal. Las sesiones
  dedicadas de unidades de negocio no tienen puente de llamadas en este cambio.
- Se avisa de videollamadas/grupos, pero se contestan desde WhatsApp.
- Las llamadas salientes funcionan mediante el puente existente; este historial
  nuevo registra las entrantes y no constituye un historial completo de salientes.

## Validación

`node --test tests/whatsappCalls.test.js tests/whatsappIncomingCalls.test.js`
cubre autenticación, permisos, exclusión entre operadores, audio PCM, aceptación,
rechazo, perdidas con el navegador desconectado, atención en otro dispositivo,
reconciliación y persistencia tras reiniciar el almacén.

Next v2 se valida con `npm run build` y ESLint sobre los componentes agregados.
`node --test tests/call-feedback.test.mjs` en Next v2 comprueba el cronómetro,
la separación de espera/conversación y el ciclo de vida de los tonos.
Cuando el servidor de desarrollo está activo, la compilación de verificación
se ejecuta en una copia temporal para no compartir `.next` con ese servidor.
Las importaciones locales del motor VoIP y del relay nativo también se comprobaron.

No se desplegó ni se hicieron llamadas reales. Antes de habilitarlo en producción
hay que comprobar audio bidireccional, cancelación desde el teléfono, llamadas
atendidas en otro dispositivo, una perdida con la pestaña cerrada y sus avisos al
reabrir, tanto en escritorio como en el navegador móvil que se vaya a utilizar.
