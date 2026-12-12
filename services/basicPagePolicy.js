// Recognize both current pages and the first basic pages created before pageType existed.
export function isBasicPage(data = {}) {
  return data.pageType === 'basic' || data.generationPurpose === 'basic-page'
    || data.source === 'crm_basic_page' || data.basicPageJob?.purpose === 'basic-page'
    || data.aiSampleJob?.purpose === 'basic-page';
}

export function basicPageJobOf(data = {}) {
  return data.basicPageJob || (data.aiSampleJob?.purpose === 'basic-page' ? data.aiSampleJob : {});
}

export function isBasicPageAvailable(data = {}) {
  return isBasicPage(data) && data.schema?.aiPage?.version === 'ai-page-v1'
    && typeof data.schema.aiPage.html === 'string' && !!data.schema.aiPage.html.trim()
    && data.archived !== true && !data.archivedAt && data.siteTemporarilyDisabled !== true;
}
