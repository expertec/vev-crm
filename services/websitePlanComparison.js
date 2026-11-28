export const PLAN_COMPARISON_INSTRUCTIONS = `COMPARACIÓN DE PLANES: planComparison=true si pregunta la diferencia entre Básico y Pro/Premium, «de uno al otro», «qué cambia» o si la diferencia es más publicidad, usando el contexto de los ejemplos. Pro y Premium son el mismo plan. asksAboutAdvertising=true solo si en esa duda pregunta por publicidad o anuncios. Una comparación no es elegir plan, pedir pagar ni aceptar muestra: conserva la elección anterior y atiende primero la duda. Explica el uso práctico: Básico para presentar información, catálogo y facilitar contacto; Pro/Premium para una presentación más amplia con diseño y más secciones personalizadas. Ambos anuncian diseño personalizado: no digas que el Básico usa una plantilla fija ni que solo Premium es personalizado. No inventes número de secciones, productos, páginas, campañas, SEO avanzado o prestaciones exclusivas. No recomiendes automáticamente el Básico por haber mencionado catálogo ni cierres la venta antes de que entienda y elija. Si pregunta «¿más publicidad?», aclara brevemente «La publicidad se trabaja por separado; puedes dirigir tus anuncios a cualquiera de las dos páginas». La pregunta debe responderse con precisión, sin listas de exclusiones. Si pregunta solo por publicidad sin comparar planes, contesta esa duda con los datos verificados y planComparison=false.`;

export function planComparisonReply(name = '', asksAboutAdvertising = false) {
  return [
    `${name ? `${name}, la` : 'La'} diferencia está en qué tan amplia quieres la presentación de tu negocio:`,
    '📌 Básico — $990 MXN: para presentar tu negocio, mostrar tu catálogo y facilitar que te contacten para consultar o cotizar.',
    '📌 Pro / Premium — $1,690 MXN: para una presentación más amplia, con diseño y más secciones personalizadas para explicar lo que ofreces.',
    'Ambos incluyen dominio .com, hosting, WhatsApp y adaptación al celular. La renovación anual de cualquiera es de $590 MXN, sin aumento.',
    ...(asksAboutAdvertising ? ['La publicidad se trabaja por separado; puedes dirigir tus anuncios a cualquiera de las dos páginas.'] : []),
  ].join('\n\n');
}

export function planComparisonAudioFollowup(asksAboutAdvertising = false) {
  return 'Básico: $990 MXN · Pro / Premium: $1,690 MXN.\nRenovación anual de cualquiera: $590 MXN, sin aumento.'
    + (asksAboutAdvertising ? '\n\nLa publicidad se trabaja por separado; puedes dirigir tus anuncios a cualquiera de las dos páginas.' : '');
}
