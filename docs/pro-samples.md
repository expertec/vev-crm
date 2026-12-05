# Muestras Pro automáticas: Vercel + Cloudflare

SuperAdmin → **Muestras Pro**: pegar la URL principal de producción de un proyecto Vercel, revisar el nombre sugerido y generar el enlace bajo `negociosweb.mx`.

El Core en `crm-nw/server` identifica el proyecto, asigna el subdominio en Vercel, obtiene los registros recomendados, crea el CNAME y los TXT de propiedad en Cloudflare y solicita la validación. Un reconciliador del Core continúa verificando DNS y HTTPS en segundo plano. El panel actualiza el estado automáticamente mientras está visible; al quedar listo habilita copiar y abrir.

Los pendientes guardados antes de esta actualización también son recogidos por el reconciliador. No es necesario agregarlos otra vez ni editar registros manualmente. La propagación y emisión del certificado dependen de los proveedores, de modo que no se promete activación inmediata.

## Configuración inicial en Render (una sola vez)

- `VERCEL_TOKEN`: acceso al equipo/proyectos de las muestras.
- `VERCEL_TEAM_ID`: equipo propietario. Se admite `VERCEL_ORG_ID`; omitir para proyectos personales.
- `VERCEL_PROJECT_ID`: proyecto de la plataforma, para evitar usarlo como muestra.
- `CLOUDFLARE_DNS_API_TOKEN`: token Cloudflare con **Zone DNS Edit** y **Zone Read**, limitado a la zona **negociosweb.mx**.
- Se reutiliza `CLOUDFLARE_API_TOKEN` si no hay token DNS dedicado y tiene esos permisos. La integración de correo existente conserva sus archivos y credenciales.
- `CLOUDFLARE_ZONE_ID` es opcional. Si se omite, el Core encuentra la zona activa por su nombre; si se proporciona, valida que corresponda a negociosweb.mx.

El token es server-only y se guarda en Environment de Render, nunca en el navegador, Firebase público, Git ni variables NEXT_PUBLIC. No hace falta crear un token por cliente.

Cloudflare: https://dash.cloudflare.com/profile/api-tokens → Create Token → Edit zone DNS. Agregar Zone Read y limitar recursos a negociosweb.mx. Crear el token y guardarlo directamente en Render. La integración no puede crear credenciales de una cuenta Cloudflare por sí misma.

## Publicación

1. Publicar el Core de Render con los módulos de DNS y reconciliación. `registerProSampleRoutes(app, { admin, db })` ya está montado en server.js y ahora inicia también el reconciliador.
2. Publicar NW para activar la actualización automática del panel y sus mensajes nuevos.
3. Configurar el token inicial si Render aún no tiene uno con permisos DNS. Los pendientes se recuperan al iniciar el Core.

No se modificaron archivos .env, el servidor de correo, las reglas de Storage ni las reglas de Firestore en esta ampliación. Se sigue usando la colección server-only `ProSampleDomainsPrivate`, protegida por las reglas ya preparadas para esta función.

## Protección de registros existentes

El cliente DNS es específico de muestras Pro:

- Solo nombres directos válidos bajo negociosweb.mx; se excluyen nombres reservados de la plataforma.
- El CNAME usa exclusivamente el destino recomendado por Vercel para el proyecto. Se crea con `proxied: false` y TTL automático.
- Si ya existe el mismo CNAME, no se duplica. Si está proxied, únicamente ese registro se cambia a DNS only.
- Si existe un A/AAAA u otro CNAME diferente en ese subdominio, se marca conflicto y no se reemplaza.
- Cada TXT se añade en `_vercel.negociosweb.mx` sin reemplazar los otros TXT existentes. Su valor debe verificar precisamente el dominio de la muestra.
- No se borran registros, no se alteran MX/correos, no se cambian nameservers y no se mueve el dominio raíz.
- Los errores de permisos o configuración aparecen como “Conectar Cloudflare”. No se marca un enlace como listo si falta propiedad, DNS, HTTPS o acceso público.

## Recuperación automática

El reconciliador arranca con el Core y consulta pendientes cada 30 segundos. Procesa como máximo tres por ciclo, respeta las reservas y programa intervalos crecientes de hasta cinco minutos por muestra. Los estados y fechas se guardan en Firestore, por lo que puede recuperar pendientes después de reinicios.

Cada intento conserva lease y token de operación para evitar que procesos concurrentes sobrescriban el estado. La verificación se limita a 60 intentos o 24 horas; si se agota, queda un error explícito y el operador puede iniciar otro intento con Verificar. El proceso de Render debe estar activo para ejecutar el trabajo; al reanudarlo recupera los pendientes guardados.

El panel solo hace GET para actualizar el estado: no repite publicaciones por su cuenta. Refresca cada 15 segundos durante los primeros cinco minutos y luego cada minuto, pausa al ocultar la pestaña y se detiene cuando no quedan pendientes o falla la sesión.

## Arquitectura

- NW `src/Pages/SuperAdminProSamplesTab.jsx`: formulario, historial, estados y actualización automática.
- NW `src/features/proSamples/sampleRequest.mjs`: acceso directo al Core, con Firebase y sin cookies; evita el tramo del dominio negociosweb.mx que devolvió HTML 502 de Cloudflare.
- NW `src/features/proSamples/readSampleResponse.mjs`: errores JSON/HTML legibles sin mostrar HTML crudo ni tokens.
- NW `app/api/admin/pro-samples/route.js`: BFF conservado por compatibilidad; no es el camino principal del formulario.
- Core `services/proSampleRoutes.mjs`: Express y autenticación con token Firebase verificado con revocación. Exige superadmin/super_admin en claims o users, o superAdmin=true; rechaza usuarios inactivos.
- Core `services/proSampleDomains.mjs`: asignación en Vercel, snapshots y verificación HTTPS.
- Core `services/proSampleCloudflare.mjs`: cliente DNS limitado a esta zona, CNAME y TXT necesarios.
- Core `services/proSampleReconciler.mjs`: comprobaciones y recuperación en segundo plano.

La URL original vercel.app sigue existiendo. El cliente recibe el subdominio de NW, que sirve directamente el proyecto Astro y sigue su producción. No hay iframe ni proxy de contenido. La indexación/canonical de la web Astro se configura por separado.

## Validación

```sh
# Core
node --test tests/proSampleDomains.test.mjs tests/proSampleRoutes.test.mjs tests/proSampleCloudflare.test.mjs tests/proSampleReconciler.test.mjs
# NW
node --test src/features/proSamples/sampleRequest.test.mjs src/features/proSamples/readSampleResponse.test.mjs src/server/proSamplesCoreProxy.test.mjs
```

Pruebas con proveedores y almacenamiento simulados: autenticación, roles, DNS-only, TXT existentes, idempotencia, respuesta perdida después de crear un registro, conflictos, zona incorrecta, scope de verificaciones, permisos, propagación, leases, límites del worker y recuperación de pendientes antiguos. Las capturas del panel usan fixtures y no prueban permisos reales de Cloudflare.

La configuración inicial y los cambios de DNS reales no se probaron con credenciales de producción en esta entrega. No se iniciaron el Core completo, WhatsApp, correo ni tareas comerciales durante las pruebas.

Referencias:
- https://developers.cloudflare.com/api/resources/dns/subresources/records/methods/create/
- https://developers.cloudflare.com/fundamentals/api/get-started/create-token/
- https://vercel.com/docs/rest-api/projects/add-a-domain-to-a-project
- https://vercel.com/docs/rest-api/domains/get-a-domain-s-configuration
