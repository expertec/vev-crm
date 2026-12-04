# Muestras Pro con subdominio de Negocios Web

SuperAdmin → **Muestras Pro** permite pegar la URL principal de producción de un proyecto independiente (`https://universidad-cristiana.vercel.app`) y obtener `https://universidad-cristiana.negociosweb.mx`. El nombre se sugiere automáticamente y puede editarse antes de crear el enlace.

La integración agrega un dominio nativo al proyecto de origen en Vercel. El navegador conserva el subdominio de NW y las rutas y recursos se sirven desde el proyecto Astro. No utiliza iframes, redirecciones a vercel.app, ni un proxy del panel. El enlace sigue la producción del proyecto, incluidos sus futuros despliegues; no fija una captura de un deployment concreto. La URL original de Vercel sigue existiendo, pero no es necesario compartirla.

## Configuración del servidor

En el servidor Core `crm-nw/server` (Render):

- `VERCEL_TOKEN`: token con acceso a los proyectos de las muestras y a los dominios/DNS administrados del equipo. Nunca `NEXT_PUBLIC_*`.
- `VERCEL_TEAM_ID`: equipo propietario de los proyectos y de negociosweb.mx. Se acepta `VERCEL_ORG_ID` como alternativa. Para proyectos personales se omite.
- `VERCEL_PROJECT_ID`: ID del proyecto de la plataforma; se utiliza además para impedir que se registre el propio panel como muestra.
- Firebase Admin existente del Core. Se verifica el token con revocación y se exige rol `superadmin`/`super_admin` en claims verificados o en `users/{uid}`, o claim `superAdmin: true`. Un usuario marcado inactivo queda rechazado. No se necesita una allowlist adicional para esta función.

NW usa `CORE_API_BASE` (server-only) o `NEXT_PUBLIC_CORE_API_BASE` ya existentes para comunicar su ruta con el Core. No necesita copiar el token de Vercel ni ejecutar la lógica de dominios en Next.js.

Publicar también `firestore.rules`. `ProSampleDomainsPrivate` debe quedar cerrado al navegador y excluido del wildcard para usuarios autenticados. No basta con agregar una regla deny: Firestore combina reglas coincidentes con OR. Solo el servidor escribe y consulta esta colección.

La configuración de Vercel para esta función pertenece a Render. No se modificaron archivos .env ni se crearon dominios o registros DNS reales. No se desplegaron el Core, el panel ni las reglas en esta entrega.

## DNS y HTTPS

El panel consulta la recomendación DNS actual de Vercel para el proyecto; no utiliza una IP fija ni un CNAME genérico inventado.

1. Si el DNS existente/wildcard ya resuelve correctamente hacia Vercel, basta la asignación del dominio al proyecto y su verificación.
2. Si hace falta un CNAME y los nameservers autoritativos de negociosweb.mx son de Vercel, el panel consulta los registros existentes y crea únicamente el registro exacto nuevo. No modifica registros anteriores ni la configuración del dominio raíz.
3. Si el DNS lo administra otro proveedor, o existe un registro diferente, el panel muestra el CNAME recomendado para configurarlo allí. Esa automatización necesita acceso al proveedor DNS; disponer únicamente de una URL vercel.app no concede permisos DNS.
4. Tras propagación, pulsa **Verificar**. El panel comprueba propiedad/configuración en Vercel y que el enlace responda por HTTPS. No marca listo si hay bloqueo de acceso, error, certificado pendiente o redirección fuera del subdominio.

La verificación automática puede necesitar más de un intento por propagación DNS/TLS. No hay polling ni cron permanente: el botón reintenta la misma muestra de forma idempotente. No se mueve un dominio que esté asignado a otro proyecto.

## Uso

- Pegar URL HTTPS de raíz del proyecto (también se acepta sin protocolo).
- Revisar el subdominio sugerido y, opcionalmente, agregar el nombre del cliente.
- **Generar enlace profesional**.
- Cuando aparezca **Listo para compartir**, usar **Copiar enlace para el cliente**.
- Si está pendiente, expandir la fila para ver DNS/verificación y usar **Verificar** después de corregirlo.

No se aceptan enlaces de preview no promovidos a producción, hosts externos, puertos, credenciales, rutas, parámetros, subdominios reservados o nombres de más de 63 caracteres. Tampoco se reemplazan dominios asociados a negocios existentes en la colección Negocios.

El resultado no cambia los metadatos, canonical, indexación ni redirecciones internas de la web Astro. Mantener `noindex` en la muestra si es una propuesta y configurar el dominio final/canonical en su proyecto al lanzarla. La protección de acceso del despliegue de Vercel también se gestiona en ese proyecto.

## Arquitectura y pruebas

- `src/features/proSamples/domainInput.mjs`: validación compartida y sugerencia de nombre.
- `src/Pages/SuperAdminProSamplesTab.jsx`: formulario, historial, estados, copiar, abrir y verificar.
- `app/api/admin/pro-samples/route.js` y `src/server/proSamplesCoreProxy.mjs`: BFF de NW que reenvía la solicitud y el ID token de Firebase al Core. Bloqueado en client portal only.
- `crm-nw/server/services/proSampleRoutes.mjs`: autenticación real del Core y registro GET/POST en Express. Montado en `server.js` después del rechazo de tokens de cliente para rutas admin.
- `crm-nw/server/services/proSampleDomains.mjs`: API Vercel, detección de proyecto, reservas transaccionales, DNS y comprobación HTTPS.
- `crm-nw/server/services/proSampleDomainInput.mjs`: validación independiente del frontend. Es la misma validación de entradas que usa el panel; ambas se conservan en sus repositorios.
- `ProSampleDomainsPrivate/{subdominio}`: asignación, estado, actor, timestamps y lease. Sin tokens de proveedores.

Las reservas evitan que dos solicitudes asignen el mismo nombre a proyectos diferentes. El lease vence a los tres minutos y el identificador de operación impide que un proceso antiguo sobrescriba un reintento posterior. Los fallos después de una asignación externa conservan el registro para poder reintentar sin duplicar dominios. No se elimina una reserva automáticamente después de un fallo externo.

```sh
# En NW
node --test src/server/proSamplesCoreProxy.test.mjs
# En crm-nw/server
node --test tests/proSampleDomains.test.mjs tests/proSampleRoutes.test.mjs
```

Pruebas con almacenamiento y proveedor simulados: autenticación en lectura/escritura, dominios reservados, aislamiento de equipos, producción, idempotencia, interrupción después de asignar dominio, exclusión de negocios existentes, concurrencia, fencing, DNS existente/externo, no filtración de tokens, errores de HTTPS/acceso y redirecciones. La comprobación de reglas incluida es estática; no sustituye ejecutar las reglas en un emulador antes de su publicación. Las capturas del panel usan fixtures aisladas: no prueban DNS o permisos reales de Vercel. La migración al Core agrega pruebas específicas de autenticación por rol, Express y proxy de NW; no inicia el Core completo ni sus tareas/servicios externos.

Referencias oficiales:
- https://vercel.com/docs/rest-api/aliases/get-an-alias
- https://vercel.com/docs/rest-api/projects/add-a-domain-to-a-project
- https://vercel.com/docs/rest-api/projects/get-a-project-domain
- https://vercel.com/docs/rest-api/domains/get-a-domain-s-configuration
- https://vercel.com/docs/rest-api/dns/list-existing-dns-records
- https://vercel.com/docs/rest-api/dns/create-a-dns-record
