'use strict';

var test = require('node:test');
var assert = require('node:assert/strict');
var fs = require('fs');
var os = require('os');
var path = require('path');
var sqlJoin = require('../scripts/sql-pontos-join');

function linhaLog(log, status, lat, lng) {
	var c = [log, 'ZZ', '1', '10', '', 'Nome', '', '01000000', 'Rua', 'S', 'R Nome', 'Cidade', 'Bairro', '1234567',
		lat, lng, lat, lat, lng, lng, status, status === 'ok' ? 'exato' : '', '', '0', '1', ''];
	return c.join('@');
}

test('sql-pontos-join: só as linhas ok, com bairro, em lotes', function (t) {
	var dir = fs.mkdtempSync(path.join(os.tmpdir(), 'sql-pontos-'));
	t.after(function () { fs.rmSync(dir, { recursive: true, force: true }); });
	fs.writeFileSync(path.join(dir, 'DNE_GEO_LOGRADOURO_ZZ.TXT'), [
		linhaLog('1', 'ok', '-23.5', '-46.6'),
		linhaLog('2', 'ambiguo', '', ''),
		linhaLog('3', 'ok', '-23.6', '-46.7')
	].join('\n') + '\n');
	fs.writeFileSync(path.join(dir, 'DNE_GEO_BAIRRO_ZZ.TXT'),
		['10', 'ZZ', '1', 'Centro', 'Cidade', '1234567', '-23.55', '-46.65', '-23.6', '-23.5', '-46.7', '-46.6', '2'].join('@') + '\n');

	var r = sqlJoin.gerar({ dir: dir, ufs: ['ZZ'], sufixo: 'teste', lote: 1 });
	assert.equal(r.logradouros, 2);
	assert.equal(r.bairros, 1);
	assert.match(r.sql, /CREATE TABLE `dne_ponto_teste`/);
	assert.match(r.sql, /CREATE TABLE `dne_bairro_ponto_teste`/);
	assert.match(r.sql, /COLLATE=utf8mb4_unicode_ci/, 'mesma collation das tabelas do DNE, ou o JOIN por ufe_sg falha');
	assert.match(r.sql, /\(1,'ZZ',-23\.5,-46\.6,-23\.5,-23\.5,-46\.6,-46\.6\)/);
	assert.doesNotMatch(r.sql, /\(2,'ZZ'/, 'ambiguo fica de fora');
	assert.equal(r.sql.match(/INSERT INTO `dne_ponto_teste`/g).length, 2, 'lote de 1 linha');
	assert.match(r.sql, /\(10,'ZZ',-23\.55,-46\.65/);
});

test('sql-pontos-join: sufixo só com letras minúsculas, dígitos e _', function () {
	assert.throws(function () { sqlJoin.parseCli(['--sufixo=x; DROP']); });
	assert.equal(sqlJoin.parseCli(['--sufixo=join6']).sufixo, 'join6');
});
