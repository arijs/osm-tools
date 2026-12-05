'use strict';

/**
 * Mede um DNE_GEO_LOGRADOURO_{UF}.TXT já gerado, sem tocar em banco: quantas
 * linhas `ok` caem
 *   - fora do polígono do próprio município (mun-poly.json), com a distância da divisa;
 *   - a mais de N km (60) do centro do município (centróide do polígono IBGE);
 *   - a mais de M km (15) do aglomerado principal do próprio setor de CEP (5 dígitos).
 * E quantos pontos se repetem em log_nu diferentes do mesmo município.
 *
 * Uso:
 *   node scripts/medir-join.js --dir=G:\dne-geo-br-join5 [--uf=PE,PA] [--out=ARQ.json]
 *     [--sede-km=60] [--setor-km=15] [--lista=ARQ.tsv]
 *
 * --lista grava um TSV com cada linha marcada (log_nu, uf, loc_nu, cep, nome,
 * lat, lng, km_fora, km_sede, km_setor) — é o que se cruza com as tabelas de
 * descarte de produção.
 */

var fs = require('fs');
var path = require('path');
var readline = require('readline');
var geo = require('../geo-cluster');
var mun = require('../mun-poly');

var UFS = ['AC', 'AL', 'AM', 'AP', 'BA', 'CE', 'DF', 'ES', 'GO', 'MA', 'MG', 'MS', 'MT', 'PA',
	'PB', 'PE', 'PI', 'PR', 'RJ', 'RN', 'RO', 'RR', 'RS', 'SC', 'SE', 'SP', 'TO'];

/**
 * Aglomerado principal de um conjunto de pontos: a célula de ~5 km mais cheia,
 * e o centro dos pontos a até `raioKm` dela (uma iteração de recentragem).
 * ponytail: heurística de moda espacial; um setor dividido meio a meio entre duas
 * cidades escolhe uma delas — com <3 pontos não há "principal" e nada é marcado.
 */
function centroPrincipal(pts, raioKm) {
	if (pts.length < 3) return null;
	var cel = new Map(), melhor = null, n = 0;
	for (var i = 0; i < pts.length; i++) {
		var k = Math.floor(pts[i].lat / 0.05) + ',' + Math.floor(pts[i].lng / 0.05);
		var c = (cel.get(k) || 0) + 1;
		cel.set(k, c);
		if (c > n) { n = c; melhor = pts[i]; }
	}
	var c0 = { lat: melhor.lat, lng: melhor.lng };
	for (var it = 0; it < 2; it++) {
		var sLat = 0, sLng = 0, m = 0;
		for (var j = 0; j < pts.length; j++) {
			if (geo.distKm(c0.lat, c0.lng, pts[j].lat, pts[j].lng) > raioKm) continue;
			sLat += pts[j].lat; sLng += pts[j].lng; m++;
		}
		if (!m) break;
		c0 = { lat: sLat / m, lng: sLng / m };
	}
	return c0;
}

function lerUf(file) {
	return new Promise(function (resolve, reject) {
		var rows = [];
		var rl = readline.createInterface({ input: fs.createReadStream(file, 'utf8'), crlfDelay: Infinity });
		rl.on('line', function (l) {
			var p = l.split('@');
			if (p[20] !== 'ok' || p[14] === '') return;
			rows.push({
				log_nu: p[0], uf: p[1], loc_nu: p[2], nome: (p[8] + ' ' + p[5]).trim(), cep: p[7],
				cidade: p[11], ibge: p[13], lat: Number(p[14]), lng: Number(p[15]), regra: p[21]
			});
		});
		rl.on('close', function () { resolve(rows); });
		rl.on('error', reject);
	});
}

function medirLinhas(rows, opts) {
	var sedeKm = opts.sedeKm, setorKm = opts.setorKm;
	var porSetor = new Map();
	rows.forEach(function (r) {
		var k = String(r.cep).slice(0, 5);
		var a = porSetor.get(k);
		if (a) a.push(r); else porSetor.set(k, [r]);
	});
	porSetor.forEach(function (pts) {
		var c = centroPrincipal(pts, setorKm);
		pts.forEach(function (r) { r.kmSetor = c ? geo.distKm(c.lat, c.lng, r.lat, r.lng) : 0; });
	});
	var ponto = new Map();
	rows.forEach(function (r) {
		var k = r.loc_nu + '|' + r.lat + '|' + r.lng;
		ponto.set(k, (ponto.get(k) || 0) + 1);
	});

	var t = {
		ok: rows.length, sem_poligono: 0, fora: 0, fora_mais_2km: 0, fora_mais_5km: 0,
		longe_sede: 0, longe_sede_e_fora: 0, longe_setor: 0, qualquer: 0, ponto_repetido: 0
	};
	var porMun = {};
	var marcadas = [];
	rows.forEach(function (r) {
		var dentro = mun.dentroDoMunicipio(r.ibge, r.lat, r.lng);
		var kmFora = 0;
		if (dentro === null) t.sem_poligono++;
		else if (!dentro) {
			kmFora = mun.distanciaDaBordaKm(r.ibge, r.lat, r.lng);
			t.fora++;
			if (kmFora > 2) t.fora_mais_2km++;
			if (kmFora > 5) t.fora_mais_5km++;
		}
		var cen = mun.centroDoMunicipio(r.ibge);
		var kmSede = cen ? geo.distKm(cen.lat, cen.lng, r.lat, r.lng) : 0;
		var longeSede = kmSede > sedeKm;
		var longeSetor = r.kmSetor > setorKm;
		if (longeSede) t.longe_sede++;
		// O centróide do IBGE de Altamira/Campo Grande/Porto Velho fica a 60–400 km
		// da cidade: "longe da sede" sozinho marca rua certa. Com o polígono, não.
		if (longeSede && dentro === false) t.longe_sede_e_fora++;
		if (longeSetor) t.longe_setor++;
		if (ponto.get(r.loc_nu + '|' + r.lat + '|' + r.lng) > 1) t.ponto_repetido++;
		var algum = (dentro === false && kmFora > 2) || longeSede || longeSetor;
		var m = porMun[r.cidade] || (porMun[r.cidade] = { ok: 0, fora: 0, longe_sede: 0, longe_setor: 0, soma_km_sede: 0 });
		m.ok++;
		if (dentro === false) m.fora++;
		if (longeSetor) m.longe_setor++;
		if (longeSede) { m.longe_sede++; m.soma_km_sede += kmSede; }
		if (!algum) return;
		t.qualquer++;
		marcadas.push([r.log_nu, r.uf, r.loc_nu, r.cep, r.nome, r.lat, r.lng,
			kmFora.toFixed(1), kmSede.toFixed(1), r.kmSetor.toFixed(1), r.regra]);
	});
	var piores = Object.keys(porMun)
		.filter(function (k) { return porMun[k].longe_sede || porMun[k].longe_setor; })
		.sort(function (a, b) {
			return (porMun[b].longe_sede + porMun[b].longe_setor) - (porMun[a].longe_sede + porMun[a].longe_setor);
		})
		.slice(0, 15)
		.map(function (k) {
			var m = porMun[k];
			return {
				cidade: k, ok: m.ok, fora: m.fora, longe_setor: m.longe_setor, longe_sede: m.longe_sede,
				media_km_sede: m.longe_sede ? Math.round(m.soma_km_sede / m.longe_sede) : 0
			};
		});
	return { totais: t, piores_municipios: piores, marcadas: marcadas };
}

function parseCli(argv) {
	var o = { dir: null, ufs: UFS, out: null, lista: null, sedeKm: 60, setorKm: 15 };
	argv.forEach(function (a) {
		if (a.indexOf('--dir=') === 0) o.dir = a.slice(6);
		else if (a.indexOf('--uf=') === 0) o.ufs = a.slice(5).toUpperCase().split(',');
		else if (a.indexOf('--out=') === 0) o.out = a.slice(6);
		else if (a.indexOf('--lista=') === 0) o.lista = a.slice(8);
		else if (a.indexOf('--sede-km=') === 0) o.sedeKm = Number(a.slice(10));
		else if (a.indexOf('--setor-km=') === 0) o.setorKm = Number(a.slice(11));
	});
	return o;
}

async function main() {
	var o = parseCli(process.argv.slice(2));
	if (!o.dir) { process.stderr.write('uso: node scripts/medir-join.js --dir=DIR [--uf=..]\n'); process.exit(1); }
	var saida = { dir: o.dir, sede_km: o.sedeKm, setor_km: o.setorKm, ufs: {} };
	var lista = o.lista ? fs.createWriteStream(o.lista, 'utf8') : null;
	if (lista) lista.write('log_nu\tuf\tloc_nu\tcep\tnome\tlat\tlng\tkm_fora\tkm_sede\tkm_setor\tregra\n');
	var cols = ['ok', 'sem_poligono', 'fora', 'fora_mais_2km', 'fora_mais_5km', 'longe_sede', 'longe_sede_e_fora',
		'longe_setor', 'qualquer', 'ponto_repetido'];
	console.log(['UF'].concat(cols).join('\t'));
	var soma = {};
	for (var i = 0; i < o.ufs.length; i++) {
		var uf = o.ufs[i];
		var file = path.join(o.dir, 'DNE_GEO_LOGRADOURO_' + uf + '.TXT');
		if (!fs.existsSync(file)) continue;
		var res = medirLinhas(await lerUf(file), o);
		saida.ufs[uf] = { totais: res.totais, piores_municipios: res.piores_municipios };
		if (lista) res.marcadas.forEach(function (m) { lista.write(m.join('\t') + '\n'); });
		cols.forEach(function (c) { soma[c] = (soma[c] || 0) + res.totais[c]; });
		console.log([uf].concat(cols.map(function (c) { return res.totais[c]; })).join('\t'));
	}
	console.log(['TOTAL'].concat(cols.map(function (c) { return soma[c] || 0; })).join('\t'));
	saida.total = soma;
	if (lista) lista.end();
	if (o.out) fs.writeFileSync(o.out, JSON.stringify(saida, null, 2), 'utf8');
}

module.exports = { centroPrincipal: centroPrincipal, medirLinhas: medirLinhas, parseCli: parseCli };

if (require.main === module) {
	main().catch(function (e) { process.stderr.write(String(e && e.stack || e) + '\n'); process.exit(2); });
}
