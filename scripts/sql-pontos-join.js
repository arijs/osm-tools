'use strict';

/**
 * Gera um .sql.gz com os pontos `ok` de um join (DNE_GEO_LOGRADOURO_{UF}) e os
 * centróides de bairro (DNE_GEO_BAIRRO_{UF}) em tabelas de apoio, para a carga
 * em produção pelo cliente mariadb (importar o arquivo; depois `UPDATE … JOIN`).
 *
 * Por que não o `osm:dne:enrich-geo` direto em produção: é um UPDATE por linha,
 * ~160 ms cada no Homehost; a carga do join5 parou em MG.
 *
 *   node scripts/sql-pontos-join.js --dir=G:\dne-geo-br-join6 --out=pontos-join6.sql.gz
 *     [--uf=PE,PA] [--sufixo=join6] [--lote=2000]
 *
 * Tabelas: `dne_ponto_{sufixo}` (log_nu, ufe_sg, lat, lng, lat_min…lng_max) e
 * `dne_bairro_ponto_{sufixo}` (bai_nu, ufe_sg, lat, lng, lat_min…lng_max).
 */

var fs = require('fs');
var path = require('path');
var zlib = require('zlib');

var UFS = ['AC', 'AL', 'AM', 'AP', 'BA', 'CE', 'DF', 'ES', 'GO', 'MA', 'MG', 'MS', 'MT', 'PA',
	'PB', 'PE', 'PI', 'PR', 'RJ', 'RN', 'RO', 'RR', 'RS', 'SC', 'SE', 'SP', 'TO'];

function parseCli(argv) {
	var o = { dir: null, out: null, ufs: UFS, sufixo: 'join6', lote: 2000 };
	argv.forEach(function (a) {
		if (a.indexOf('--dir=') === 0) o.dir = a.slice(6);
		else if (a.indexOf('--out=') === 0) o.out = a.slice(6);
		else if (a.indexOf('--uf=') === 0) o.ufs = a.slice(5).toUpperCase().split(',');
		else if (a.indexOf('--sufixo=') === 0) o.sufixo = a.slice(9);
		else if (a.indexOf('--lote=') === 0) o.lote = Number(a.slice(7));
	});
	if (!/^[a-z0-9_]+$/.test(o.sufixo)) throw new Error('--sufixo só com [a-z0-9_]: ' + o.sufixo);
	return o;
}

function num(v) {
	var f = Number(v);
	if (v === '' || v === undefined || !isFinite(f)) throw new Error('coordenada inválida: ' + v);
	return String(f);
}

/**
 * Linhas do arquivo → tuplas SQL. `pick(p)` devolve [id, uf, lat, lng, latMin,
 * latMax, lngMin, lngMax] ou null para pular.
 */
function tuplas(file, pick) {
	var out = [];
	fs.readFileSync(file, 'utf8').split(/\r?\n/).forEach(function (l) {
		if (!l) return;
		var v = pick(l.split('@'));
		if (!v) return;
		if (!/^\d+$/.test(v[0]) || !/^[A-Z]{2}$/.test(v[1])) throw new Error('linha inválida: ' + l.slice(0, 80));
		out.push('(' + v[0] + ",'" + v[1] + "'," + v.slice(2).map(num).join(',') + ')');
	});
	return out;
}

function tabela(nome, chave) {
	return 'DROP TABLE IF EXISTS `' + nome + '`;\n' +
		'CREATE TABLE `' + nome + '` (\n' +
		'  `' + chave + '` int(10) unsigned NOT NULL PRIMARY KEY,\n' +
		'  `ufe_sg` char(2) NOT NULL,\n' +
		'  `lat` double NOT NULL, `lng` double NOT NULL,\n' +
		'  `lat_min` double NOT NULL, `lat_max` double NOT NULL,\n' +
		'  `lng_min` double NOT NULL, `lng_max` double NOT NULL,\n' +
		'  KEY `ufe_sg` (`ufe_sg`)\n' +
		// Mesma collation das tabelas do DNE: com a padrão do servidor o JOIN por ufe_sg falha.
		') ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;\n';
}

function inserts(nome, chave, rows, lote) {
	var s = '';
	for (var i = 0; i < rows.length; i += lote) {
		s += 'INSERT INTO `' + nome + '` (`' + chave + '`,`ufe_sg`,`lat`,`lng`,`lat_min`,`lat_max`,`lng_min`,`lng_max`) VALUES\n' +
			rows.slice(i, i + lote).join(',\n') + ';\n';
	}
	return s;
}

/** Monta o SQL inteiro (string). Exportado para teste. */
function gerar(o) {
	var tLog = 'dne_ponto_' + o.sufixo, tBai = 'dne_bairro_ponto_' + o.sufixo;
	var logs = [], bais = [], porUf = {};
	o.ufs.forEach(function (uf) {
		var fl = path.join(o.dir, 'DNE_GEO_LOGRADOURO_' + uf + '.TXT');
		if (!fs.existsSync(fl)) throw new Error('falta ' + fl);
		// DNE_GEO_LOGRADOURO: 0 log_nu, 1 uf, 14..19 lat lng latMin latMax lngMin lngMax, 20 status
		var l = tuplas(fl, function (p) {
			return p[20] === 'ok' && p[14] !== '' ? [p[0], p[1]].concat(p.slice(14, 20)) : null;
		});
		porUf[uf] = l.length;
		logs = logs.concat(l);
		var fb = path.join(o.dir, 'DNE_GEO_BAIRRO_' + uf + '.TXT');
		// DNE_GEO_BAIRRO: 0 bai_nu, 1 uf, 6..11 lat lng latMin latMax lngMin lngMax
		if (fs.existsSync(fb)) bais = bais.concat(tuplas(fb, function (p) { return [p[0], p[1]].concat(p.slice(6, 12)); }));
	});
	var sql = '-- gerado por osm-tools/scripts/sql-pontos-join.js de ' + o.dir + '\n' +
		'-- UFs: ' + o.ufs.join(',') + ' | logradouros ok: ' + logs.length + ' | bairros: ' + bais.length + '\n' +
		'SET NAMES utf8mb4;\n' +
		tabela(tLog, 'log_nu') + inserts(tLog, 'log_nu', logs, o.lote) +
		tabela(tBai, 'bai_nu') + inserts(tBai, 'bai_nu', bais, o.lote);
	return { sql: sql, logradouros: logs.length, bairros: bais.length, porUf: porUf };
}

module.exports = { gerar: gerar, parseCli: parseCli };

if (require.main === module) {
	var o = parseCli(process.argv.slice(2));
	if (!o.dir || !o.out) {
		process.stderr.write('uso: node scripts/sql-pontos-join.js --dir=DIR --out=ARQ.sql.gz\n');
		process.exit(1);
	}
	var r = gerar(o);
	fs.writeFileSync(o.out, /\.gz$/.test(o.out) ? zlib.gzipSync(r.sql, { level: 9 }) : r.sql);
	process.stderr.write('logradouros=' + r.logradouros + ' bairros=' + r.bairros + ' → ' + o.out + '\n');
}
