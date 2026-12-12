import test from 'node:test';
import assert from 'node:assert/strict';
import { replacementProfile, referencePatch, SOURCE_EMAIL, TARGET_EMAIL } from '../scripts/replaceCrmSuperAdmin.mjs';

test('habilita la cuenta existente conservando perfil y permisos, sin copiar la identidad de prueba', () => {
  const result = replacementProfile({ role: 'superAdmin', permissions: { canManageAgents: true }, email: SOURCE_EMAIL, name: 'Prueba' }, { name: 'Sergio', customSetting: 'keep', permissions: { canViewAllLeads: true } });
  assert.equal(result.role, 'superAdmin'); assert.equal(result.active, true); assert.equal(result.email, TARGET_EMAIL);
  assert.equal(result.name, 'Sergio'); assert.equal(result.customSetting, 'keep');
  assert.deepEqual(result.permissions, { canManageAgents: true, canViewAllLeads: true });
  assert.equal(result.password, undefined);
});
test('no promueve desde una identidad sin permiso ni reactiva un bloqueo del destino', () => {
  assert.throws(() => replacementProfile({ role: 'admin' }), /superadmin/);
  assert.throws(() => replacementProfile({ role: 'superAdmin', active: false }), /superadmin/);
  assert.throws(() => replacementProfile({ role: 'superAdmin' }, { active: false }), /bloqueo/);
});
test('reasigna solo vínculos operativos que aún pertenecen al usuario retirado', () => {
  assert.deepEqual(referencePatch({ assignedTo: 'another-user', createdBy: 'mbar538NNKc6MTJj34CuGav8sst2' }, 'assignedTo'), {});
  const data = { assignedTo: 'mbar538NNKc6MTJj34CuGav8sst2', assignedToEmail: SOURCE_EMAIL, assignedToName: 'Prueba', createdBy: 'mbar538NNKc6MTJj34CuGav8sst2' };
  assert.deepEqual(referencePatch(data, 'assignedTo'), { assignedTo: 'comapa-admin-sergio', assignedToEmail: TARGET_EMAIL, assignedToName: 'Sergio' });
  assert.equal(data.createdBy, 'mbar538NNKc6MTJj34CuGav8sst2');
});
