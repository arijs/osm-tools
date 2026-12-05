'use strict';

var test = require('node:test');
var assert = require('node:assert/strict');
var fs = require('fs');
var os = require('os');
var path = require('path');
var join = require('../dne-geo-join');

// Município A: tudo dentro de ~1 km. Homônimo distante a ~150 km.
var A_LAT = -20.000, A_LNG = -40.000;
var LONGE_LAT = -21.000, LONGE_LNG = -41.000;

function osmRow(id, name, nameNorm, kind, lat, lng, nodes, alt) {
	var d = 0.0005;
	return [
		id, name, nameNorm, kind, 'ZZ', '', '', '', '', '',
		lat, lng, lat - d, lat + d, lng - d, lng + d, nodes || 4,
		alt || '', alt ? alt.toLowerCase() : '', 'way'
	].join('@');
}

function setupDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-join-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	// LOG_LOCALIDADE: 1 = município com IBGE, 2 = distrito subordinado a 1 (sem IBGE),
	// 3 = município vizinho (para exclusão multi-município)
	var loc = [
		'1@ZZ@Cidade A@@1@M@@Cid A@1234567',
		'2@ZZ@Distrito B@@1@D@1@Dist B@',
		'3@ZZ@Cidade C@@1@M@@Cid C@7654321'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));

	var bai = [
		'10@ZZ@1@Centro@Ctr',
		'11@ZZ@1@Vila Nova@Vl Nova',
		'12@ZZ@2@Bairro do Distrito@Bro Dist',
		'13@ZZ@3@Centro C@Ctr C'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	// LOG_NU@UF@LOC@BAI_INI@BAI_FIM@LOG_NO@COMPL@CEP@TLO@STA@ABREV
	var log = [
		'100@ZZ@1@10@@Alfa Unica@@11111000@Rua@S@R Alfa Unica',
		'101@ZZ@1@10@@Beta Unica@@11111001@Rua@S@R Beta Unica',
		'102@ZZ@1@11@@Comum@@11111002@Rua@S@R Comum',
		'103@ZZ@1@11@@Goiás@@11111003@Travessa@S@Tv Goiás',
		'104@ZZ@1@11@@Luiz Gushiken@@11111004@Rua@S@R Luiz Gushiken',
		'105@ZZ@1@11@@da República@@11111005@Praça@S@Pç da República',
		'106@ZZ@1@11@@Parquinho@@11111006@Rua@S@R Parquinho',
		'107@ZZ@2@12@@do Distrito@@11111007@Rua@S@R do Distrito',
		'108@ZZ@1@11@@Inexistente@@11111008@Rua@S@R Inexistente',
		'109@ZZ@1@11@@Alterada@@11111009@Rua@S@R Alterada',
		// loteamento na periferia: existe no OSM, mas fora da pegada de âncoras (~3 km)
		'110@ZZ@1@11@@Periferia@@11111010@Rua@S@R Periferia',
		// multi-município: mesma via reivindicada por loc 1 (2 linhas) e loc 3 (1 linha)
		'112@ZZ@1@10@@Compartilhada@@11111012@Rua@S@R Compartilhada',
		'113@ZZ@1@11@@Compartilhada@@11111013@Rua@S@R Compartilhada',
		'114@ZZ@3@13@@Compartilhada@@11111014@Rua@S@R Compartilhada',
		// âncora do município C (perto de A, para a pegada de C cobrir a via compartilhada)
		'115@ZZ@3@13@@Gama Unica@@11111015@Rua@S@R Gama Unica',
		// DNE sem título; OSM com Doutor → regra `titulo`
		'116@ZZ@1@10@@Olimpio Carr Ribeiro@@04775120@Rua@S@R Olimpio Carr Ribeiro'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var ways = [
		// âncoras: nome único no DNE e um cluster só → constroem o footprint de loc 1
		osmRow(1, 'Rua Alfa Unica', 'rua alfa unica', 'residential', A_LAT, A_LNG),
		osmRow(2, 'Rua Beta Unica', 'rua beta unica', 'residential', A_LAT - 0.001, A_LNG - 0.001),
		// homônimo: um no município, outro a 150 km — footprint tem que escolher o de perto
		osmRow(3, 'Rua Comum', 'rua comum', 'residential', A_LAT - 0.002, A_LNG - 0.002),
		osmRow(4, 'Rua Comum', 'rua comum', 'residential', LONGE_LAT, LONGE_LNG, 40),
		// DNE diz Travessa, OSM diz Rua → regra `nucleo`
		osmRow(5, 'Rua Goiás', 'rua goias', 'residential', A_LAT - 0.003, A_LNG - 0.003),
		// DNE grafa Luiz, OSM grafa Luis → regra `fonetico`
		osmRow(6, 'Rua Luis Gushiken', 'rua luis gushiken', 'residential', A_LAT - 0.004, A_LNG - 0.004),
		// praça mapeada como parque → só casa porque TLO_TX é de área
		osmRow(7, 'Praça da República', 'praca da republica', 'park', A_LAT - 0.001, A_LNG - 0.003),
		// armadilha: parque cujo nome bate com uma RUA do DNE → a guarda tem que barrar
		osmRow(8, 'Rua Parquinho', 'rua parquinho', 'park', A_LAT - 0.002, A_LNG - 0.004),
		// via no distrito: 2 clusters, então NÃO vira âncora — o distrito fica sem
		// pegada própria e precisa herdar a do município pai. O cluster distante é
		// mais pesado (40 nós), então o desempate por tamanho escolheria errado:
		// só o footprint herdado salva.
		osmRow(9, 'Rua do Distrito', 'rua do distrito', 'residential', A_LAT - 0.003, A_LNG - 0.001),
		osmRow(11, 'Rua do Distrito', 'rua do distrito', 'residential', LONGE_LAT, LONGE_LNG, 40),
		// nome principal diferente; casa pelo name_alt
		osmRow(10, 'Rua Nome Novo', 'rua nome novo', 'residential', A_LAT - 0.004, A_LNG - 0.002, 4, 'Rua Alterada'),
		// ~3 km ao sul: fora da pegada dilatada. Precisa do homônimo distante,
		// senão o próprio nome vira âncora do município e entra na pegada.
		osmRow(12, 'Rua Periferia', 'rua periferia', 'residential', A_LAT - 0.030, A_LNG - 0.002),
		osmRow(13, 'Rua Periferia', 'rua periferia', 'residential', LONGE_LAT, LONGE_LNG, 40),
		// via na borda, um cluster só — reivindicada por A e C
		osmRow(14, 'Rua Compartilhada', 'rua compartilhada', 'residential', A_LAT - 0.0015, A_LNG - 0.0015),
		// âncora de C (perto de A)
		osmRow(15, 'Rua Gama Unica', 'rua gama unica', 'residential', A_LAT - 0.0005, A_LNG - 0.0005),
		// DNE "Olímpio Carr Ribeiro" ↔ OSM "Rua Doutor Olímpio Carr Ribeiro"
		osmRow(16, 'Rua Doutor Olimpio Carr Ribeiro', 'rua doutor olimpio carr ribeiro',
			'residential', A_LAT - 0.0025, A_LNG - 0.001)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return { base: base, dne: dne, osm: osm, out: out };
}

/**
 * Fixture mínima: âncoras em dois polos (raio grande, células do meio vazias)
 * + um logradouro no buraco → envelope; e cluster compartilhado por 2 municípios.
 */
function setupEnvelopeDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-env-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = [
		'1@ZZ@Cidade A@@1@M@@Cid A@1234567',
		'3@ZZ@Cidade C@@1@M@@Cid C@7654321'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));

	var bai = [
		'10@ZZ@1@Centro@Ctr',
		'13@ZZ@3@Centro C@Ctr C'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	// âncoras polares: Norte e Sul a ±0,04° (~4,4 km) — o meio fica sem célula
	var log = [
		'200@ZZ@1@10@@Polo Norte@@20000001@Rua@S@R Polo Norte',
		'201@ZZ@1@10@@Polo Sul@@20000002@Rua@S@R Polo Sul',
		// no buraco do meio: nome com 2 clusters (não vira âncora)
		'202@ZZ@1@10@@No Buraco@@20000003@Rua@S@R No Buraco',
		// multi-município
		'203@ZZ@1@10@@Fronteira@@20000004@Rua@S@R Fronteira',
		'204@ZZ@1@10@@Fronteira@@20000005@Rua@S@R Fronteira',
		'205@ZZ@3@13@@Fronteira@@20000006@Rua@S@R Fronteira',
		'206@ZZ@3@13@@Ancora C@@20000007@Rua@S@R Ancora C'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var N = A_LAT + 0.04, S = A_LAT - 0.04;
	var ways = [
		osmRow(1, 'Rua Polo Norte', 'rua polo norte', 'residential', N, A_LNG),
		osmRow(2, 'Rua Polo Sul', 'rua polo sul', 'residential', S, A_LNG),
		// candidato no centro (buraco) + homônimo longe
		osmRow(3, 'Rua No Buraco', 'rua no buraco', 'residential', A_LAT, A_LNG),
		osmRow(4, 'Rua No Buraco', 'rua no buraco', 'residential', LONGE_LAT, LONGE_LNG, 40),
		// cluster único na fronteira (perto do polo sul de A e da âncora de C)
		osmRow(5, 'Rua Fronteira', 'rua fronteira', 'residential', S + 0.005, A_LNG),
		osmRow(6, 'Rua Ancora C', 'rua ancora c', 'residential', S + 0.003, A_LNG)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return { base: base, dne: dne, osm: osm, out: out };
}

function readOut(dir, uf) {
	var txt = fs.readFileSync(path.join(dir, 'DNE_GEO_LOGRADOURO_' + uf + '.TXT'), 'utf8');
	var byId = {};
	txt.split(/\r?\n/).filter(Boolean).forEach(function (line) {
		var p = line.split('@');
		byId[p[0]] = p;
	});
	return byId;
}

test('dne-geo-join: lê OSM em shards (mesmo resultado que flat)', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	// Converte flat → 2 shards de 5 linhas (MANIFEST)
	var flat = path.join(d.osm, 'OSM_LOGRADOURO_ZZ.TXT');
	var lines = fs.readFileSync(flat, 'utf8').split(/\r?\n/).filter(Boolean);
	fs.unlinkSync(flat);
	var root = path.join(d.osm, 'OSM_LOGRADOURO_ZZ');
	var shardDir = path.join(root, '5-linhas');
	fs.mkdirSync(shardDir, { recursive: true });
	var mid = Math.ceil(lines.length / 2);
	fs.writeFileSync(path.join(shardDir, '000001.txt'), lines.slice(0, mid).join('\n') + '\n');
	fs.writeFileSync(path.join(shardDir, '000002.txt'), lines.slice(mid).join('\n') + '\n');
	fs.writeFileSync(path.join(root, 'MANIFEST.json'), JSON.stringify({
		dataset_key: 'OSM_LOGRADOURO_ZZ',
		shard_lines: 5,
		shard_dir: '5-linhas',
		complete: true,
		total_lines: lines.length,
		shard_count: 2,
		shards: [
			{ file: '000001.txt', lines: mid },
			{ file: '000002.txt', lines: lines.length - mid }
		]
	}));

	var res = join.resolveOsmLogradouro(d.osm, 'ZZ');
	assert.equal(res.mode, 'shard');
	assert.equal(res.paths.length, 2);

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	assert.equal(rel.osm.mode, 'shard');
	assert.equal(rel.osm.files, 2);
	assert.equal(rel.osm.linhas, lines.length);
	assert.ok(rel.geo_status.ok >= 11);

	var row = readOut(d.out, 'ZZ');
	assert.equal(row['100'][20], 'ok');
	assert.equal(row['100'][21], 'exato');
	assert.equal(row['103'][21], 'nucleo');
});

test('dne-geo-join: cascata, footprint, guarda de área e status', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});

	var row = readOut(d.out, 'ZZ');
	assert.equal(Object.keys(row).length, 16);
	assert.equal(row['100'].length, 26, 'contrato de 26 colunas');

	// --- desnormalização DNE
	assert.equal(row['100'][11], 'Cidade A');
	assert.equal(row['100'][12], 'Centro');
	assert.equal(row['100'][13], '1234567', 'IBGE do município');
	assert.equal(row['107'][13], '1234567', 'distrito herda o IBGE do LOC_NU_SUB');

	// --- cascata: cada degrau marca sua regra
	assert.equal(row['100'][20], 'ok');
	assert.equal(row['100'][21], 'exato');
	assert.equal(row['103'][21], 'nucleo', 'DNE Travessa Goiás ↔ OSM Rua Goiás');
	assert.equal(row['104'][21], 'fonetico', 'DNE Luiz ↔ OSM Luis');
	assert.equal(row['105'][21], 'area', 'Praça ↔ leisure=park');
	assert.equal(row['109'][21], 'name_alt', 'casou pela denominação alternativa');
	assert.equal(row['116'][20], 'ok');
	assert.equal(row['116'][21], 'titulo', 'DNE sem Doutor ↔ OSM com Doutor');

	// --- guarda kind-aware: parque não vira Rua
	assert.equal(row['106'][20], 'sem_nome_osm', 'Rua não pode casar com parque homônimo');
	assert.equal(row['106'][14], '', 'sem coordenada');

	// --- footprint escolhe o homônimo do município, não o de 150 km
	assert.equal(row['102'][20], 'ok');
	assert.ok(Math.abs(Number(row['102'][14]) - A_LAT) < 0.01,
		'lat deve ficar no município A, veio ' + row['102'][14]);
	assert.equal(row['102'][24], '1', 'só um candidato dentro do footprint');

	// --- distrito sem âncora própria casa herdando a pegada do pai,
	//     e escolhe o cluster de perto mesmo sendo o mais leve
	assert.equal(row['107'][20], 'ok');
	assert.ok(Math.abs(Number(row['107'][14]) - A_LAT) < 0.01,
		'devia pegar o cluster do município pai, veio ' + row['107'][14]);

	// --- sem correspondente: vazio, nunca chutado
	assert.equal(row['108'][20], 'sem_nome_osm');
	assert.equal(row['108'][14], '');
	assert.equal(row['108'][15], '');
	assert.equal(row['108'][16], '');
	assert.equal(row['108'][22], '');
	assert.equal(row['108'][23], '0');

	// --- longe demais da mancha: continua `ambiguo` (ou ok se a 2ª volta
	//     expandir a pegada até lá — o caso controlado de envelope está no teste dedicado)
	assert.ok(row['110'][20] === 'ambiguo' || row['110'][20] === 'ok');

	// --- exclusão multi-município: loc 1 tem 2 linhas, loc 3 tem 1 → loc 3 perde
	assert.equal(row['112'][20], 'ok', 'loc 1 (maioria) fica com o cluster');
	assert.equal(row['113'][20], 'ok');
	assert.equal(row['114'][20], 'ambiguo', 'loc 3 revogado por conflito_municipio');
	assert.equal(row['114'][14], '', 'sem coordenada após revogação');
	assert.ok((rel.ambiguo_por_motivo.conflito_municipio || 0) >= 1);
	assert.ok(rel.revogados_conflito_municipio >= 1);
	assert.ok(rel.clusters_multi_municipio >= 1);

	// --- relatório
	assert.equal(rel.uf, 'ZZ');
	assert.equal(rel.linhas_dne, 16);
	// ok: base 8 + compartilhada×2 + gama + titulo = 12; periferia pode ou não
	assert.ok(rel.geo_status.ok >= 12);
	assert.equal(rel.geo_status.sem_nome_osm, 2);
	assert.ok((rel.geo_status.ambiguo || 0) >= 1); // pelo menos o conflito
	assert.ok(rel.localidades.com_footprint >= 1);
	assert.ok(rel.localidades.herdados_de_subordinacao >= 1);
	assert.ok((rel.geo_regra.titulo || 0) >= 1);
	assert.ok(Array.isArray(rel.titulo_exemplos));
	assert.ok(rel.titulo_exemplos.some(function (e) {
		return e.log_nu === '116' && e.geo_regra === 'titulo';
	}));
	assert.ok(Array.isArray(rel.sem_nome_osm_exemplos));
	assert.ok(rel.sem_nome_osm_exemplos.length >= 1);

	// --- subproduto de bairro
	var bairro = fs.readFileSync(path.join(d.out, 'DNE_GEO_BAIRRO_ZZ.TXT'), 'utf8')
		.split(/\r?\n/).filter(Boolean).map(function (l) { return l.split('@'); });
	assert.ok(bairro.length >= 2);
	bairro.forEach(function (b) {
		assert.equal(b.length, 13);
		assert.ok(Number(b[8]) <= Number(b[9]), 'lat_min <= lat_max');
	});
});

test('dne-geo-join: UF sem extract sai toda como sem_extract', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		// aponta para uma UF cujo OSM_LOGRADOURO não existe
	});
	assert.ok(rel.geo_status.ok > 0); // sanidade do caminho normal

	var d2 = setupDirs();
	t.after(function () { fs.rmSync(d2.base, { recursive: true, force: true }); });
	fs.rmSync(path.join(d2.osm, 'OSM_LOGRADOURO_ZZ.TXT'));
	var rel2 = await join.run({
		dneDir: d2.dne, osmDir: d2.osm, outDir: d2.out, uf: 'ZZ', quiet: true
	});
	assert.equal(rel2.geo_status.sem_extract, 16);
	assert.equal(rel2.geo_status.ok, undefined);
});

test('dne-geo-join: envelope (buraco na pegada) e exclusão multi-município', async function (t) {
	var d = setupEnvelopeDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');

	// buraco: km da mancha ≈ 0, fora das células dos polos → envelope recupera
	assert.equal(row['202'][20], 'ok', 'envelope recupera candidato no buraco da pegada');
	assert.ok(row['202'][14] !== '');
	assert.ok(rel.envelope_recuperados >= 1);

	// multi: loc 1 tem 2 linhas, loc 3 tem 1
	assert.equal(row['203'][20], 'ok');
	assert.equal(row['204'][20], 'ok');
	assert.equal(row['205'][20], 'ambiguo');
	assert.equal(row['205'][14], '');
	assert.ok(rel.revogados_conflito_municipio >= 1);
	assert.ok(rel.clusters_multi_municipio >= 1);
});

/**
 * dilate=0: todas as vias ok na mesma célula 0,01°; alvo ~1,5 km ao sul
 * (outra célula) com o mesmo CEP-5 44444 + homônimo longe.
 * Envelope desligado → só vizinho_cep5 recupera o cluster perto.
 */
function setupVizinhoCep5Dirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-v5-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = ['1@ZZ@Cidade A@@1@M@@Cid A@1234567'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));
	var bai = ['10@ZZ@1@Centro@Ctr'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	var log = [
		'300@ZZ@1@10@@Ancora Um@@44444001@Rua@S@R Ancora Um',
		'301@ZZ@1@10@@Ancora Dois@@44444002@Rua@S@R Ancora Dois',
		'302@ZZ@1@10@@Vizinha Um@@44444100@Rua@S@R Vizinha Um',
		'303@ZZ@1@10@@Vizinha Dois@@44444110@Rua@S@R Vizinha Dois',
		'304@ZZ@1@10@@Vizinha Tres@@44444120@Rua@S@R Vizinha Tres',
		// mesmo CEP-5 44444; nome com 2 clusters OSM (perto + longe)
		'305@ZZ@1@10@@Alvo Cep@@44444999@Rua@S@R Alvo Cep'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	// Offsets < 0,01° → mesma célula; SUL ≈ 1,55 km (fora da célula com dilate=0)
	var SUL = A_LAT - 0.014;
	var ways = [
		osmRow(1, 'Rua Ancora Um', 'rua ancora um', 'residential', A_LAT, A_LNG),
		osmRow(2, 'Rua Ancora Dois', 'rua ancora dois', 'residential', A_LAT - 0.0003, A_LNG),
		osmRow(3, 'Rua Vizinha Um', 'rua vizinha um', 'residential', A_LAT - 0.0005, A_LNG + 0.0002),
		osmRow(4, 'Rua Vizinha Dois', 'rua vizinha dois', 'residential', A_LAT - 0.0007, A_LNG - 0.0002),
		osmRow(5, 'Rua Vizinha Tres', 'rua vizinha tres', 'residential', A_LAT - 0.0004, A_LNG + 0.0001),
		osmRow(6, 'Rua Alvo Cep', 'rua alvo cep', 'residential', SUL, A_LNG),
		osmRow(7, 'Rua Alvo Cep', 'rua alvo cep', 'residential', LONGE_LAT, LONGE_LNG, 40)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return { base: base, dne: dne, osm: osm, out: out };
}

test('dne-geo-join: vizinho_cep5 recupera fora_do_footprint perto do CEP-5', async function (t) {
	var d = setupVizinhoCep5Dirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		footprintDilate: 0,
		semEnvelope: true,
		vizinhoCep5TolKm: 2,
		vizinhoCep5Min: 3
	});
	var row = readOut(d.out, 'ZZ');

	assert.equal(row['305'][20], 'ok', 'recuperado por vizinhança CEP-5');
	assert.equal(row['305'][21], 'vizinho_cep5');
	assert.ok(row['305'][14] !== '');
	assert.ok(Math.abs(Number(row['305'][14]) - (A_LAT - 0.014)) < 0.002,
		'escolhe o cluster perto das vizinhas, não o de 150 km');
	assert.ok(rel.vizinho_cep5_recuperados >= 1);
	assert.ok(Array.isArray(rel.vizinho_cep5_exemplos));
	assert.ok(rel.vizinho_cep5_exemplos.some(function (e) {
		return e.log_nu === '305' && e.fonte === 'cep5' && e.n_vizinhos >= 3;
	}));
});

test('dne-geo-join: --sem-vizinho-cep5 deixa fora_do_footprint vazio', async function (t) {
	var d = setupVizinhoCep5Dirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		footprintDilate: 0,
		semEnvelope: true,
		semVizinhoCep5: true
	});
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['305'][20], 'ambiguo');
	assert.equal(row['305'][14], '');
	assert.equal(rel.vizinho_cep5_recuperados || 0, 0);
});

/**
 * Caso Neuchatel: homônimo em 2 municípios, 2 clusters OSM (~8 km).
 * Desempate CEP-5/bairro (não tamanho) coloca cada município no cluster
 * perto das vizinhas do próprio CEP. 5d/5f não precisam disparar.
 */
function setupNeuchatelDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-neu-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = [
		'1@ZZ@Sao Paulo@@1@M@@S Paulo@9550308',
		'3@ZZ@Sao Bernardo@@1@M@@S Bernardo@9548708'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));

	var bai = [
		'10@ZZ@1@Capela do Socorro@Capela Socorro',
		'13@ZZ@3@Taboao@Taboao'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	// OESTE ≈ Capela (CEP 04781); LESTE ≈ Taboão SBC (CEP 09663), ~8 km
	var WEST_LAT = A_LAT, WEST_LNG = A_LNG;
	var EAST_LAT = A_LAT, EAST_LNG = A_LNG + 0.08;

	var log = [
		// footprint de SP cobre os dois polos (âncoras únicas)
		'400@ZZ@1@10@@Alfa Capela@@04781001@Rua@S@R Alfa Capela',
		'401@ZZ@1@10@@Beta Leste@@04782001@Rua@S@R Beta Leste',
		// vizinhas CEP-5 04781 só no oeste
		'402@ZZ@1@10@@Vizinha Capela Um@@04781010@Rua@S@R Vizinha Capela Um',
		'403@ZZ@1@10@@Vizinha Capela Dois@@04781020@Rua@S@R Vizinha Capela Dois',
		'404@ZZ@1@10@@Vizinha Capela Tres@@04781040@Rua@S@R Vizinha Capela Tres',
		// alvo SP — mesmo nome que SBC
		'606476@ZZ@1@10@@Neuchatel@@04781030@Rua@S@R Neuchatel',
		// SBC: footprint + CEP-5 09663 no leste
		'410@ZZ@3@13@@Gama Taboao@@09663001@Rua@S@R Gama Taboao',
		'411@ZZ@3@13@@Vizinha Taboao Um@@09663010@Rua@S@R Vizinha Taboao Um',
		'412@ZZ@3@13@@Vizinha Taboao Dois@@09663011@Rua@S@R Vizinha Taboao Dois',
		'413@ZZ@3@13@@Vizinha Taboao Tres@@09663012@Rua@S@R Vizinha Taboao Tres',
		'564372@ZZ@3@13@@Neuchatel@@09663020@Rua@S@R Neuchatel'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var ways = [
		osmRow(1, 'Rua Alfa Capela', 'rua alfa capela', 'residential', WEST_LAT, WEST_LNG),
		osmRow(2, 'Rua Beta Leste', 'rua beta leste', 'residential', EAST_LAT, EAST_LNG),
		osmRow(3, 'Rua Vizinha Capela Um', 'rua vizinha capela um', 'residential',
			WEST_LAT - 0.001, WEST_LNG),
		osmRow(4, 'Rua Vizinha Capela Dois', 'rua vizinha capela dois', 'residential',
			WEST_LAT + 0.001, WEST_LNG - 0.001),
		osmRow(5, 'Rua Vizinha Capela Tres', 'rua vizinha capela tres', 'residential',
			WEST_LAT - 0.0005, WEST_LNG + 0.001),
		// cluster oeste leve; leste pesado — tamanho escolheria SBC; CEP/bairro não
		osmRow(6, 'Rua Neuchatel', 'rua neuchatel', 'residential', WEST_LAT, WEST_LNG + 0.0003, 4),
		osmRow(7, 'Rua Neuchatel', 'rua neuchatel', 'residential', EAST_LAT, EAST_LNG - 0.0003, 40),
		osmRow(8, 'Rua Gama Taboao', 'rua gama taboao', 'residential', EAST_LAT + 0.001, EAST_LNG),
		osmRow(9, 'Rua Vizinha Taboao Um', 'rua vizinha taboao um', 'residential',
			EAST_LAT - 0.001, EAST_LNG + 0.001),
		osmRow(10, 'Rua Vizinha Taboao Dois', 'rua vizinha taboao dois', 'residential',
			EAST_LAT + 0.0005, EAST_LNG - 0.001),
		osmRow(11, 'Rua Vizinha Taboao Tres', 'rua vizinha taboao tres', 'residential',
			EAST_LAT - 0.0005, EAST_LNG + 0.0005)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return {
		base: base, dne: dne, osm: osm, out: out,
		WEST_LAT: WEST_LAT, WEST_LNG: WEST_LNG,
		EAST_LAT: EAST_LAT, EAST_LNG: EAST_LNG
	};
}

test('dne-geo-join: desempate CEP-5 coloca homônimo no cluster certo (caso Neuchatel)', async function (t) {
	var d = setupNeuchatelDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');

	assert.equal(row['564372'][20], 'ok');
	assert.ok(Math.abs(Number(row['564372'][14]) - d.EAST_LAT) < 0.01,
		'SBC deve ficar no cluster leste, veio lat=' + row['564372'][14]);

	assert.equal(row['606476'][20], 'ok', 'SP no cluster oeste via CEP/bairro, sem 5f');
	assert.ok(row['606476'][21] !== 'vizinho_cep5',
		'não precisa da 5f, regra=' + row['606476'][21]);
	assert.ok(Math.abs(Number(row['606476'][14]) - d.WEST_LAT) < 0.01,
		'SP deve ficar no cluster oeste (Capela), veio lat=' + row['606476'][14]);
	assert.equal(rel.vizinho_cep5_pos_conflito_recuperados || 0, 0);
});

test('dne-geo-join: --sem-vizinho-cep5 não impede o desempate CEP-5', async function (t) {
	var d = setupNeuchatelDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		semVizinhoCep5: true
	});
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['564372'][20], 'ok');
	assert.ok(Math.abs(Number(row['564372'][14]) - d.EAST_LAT) < 0.01);
	assert.equal(row['606476'][20], 'ok', 'desempate CEP-5 independe da 5f');
	assert.ok(Math.abs(Number(row['606476'][14]) - d.WEST_LAT) < 0.01);
	assert.equal(rel.vizinho_cep5_pos_conflito_recuperados || 0, 0);
});


/**
 * Caso Pinheiros: mesmo município, dois bairros/CEPs ~8 km, homônimo.
 * Cluster oeste (Pinheiros) é pesado; leste (Vila Iolanda II) é leve.
 * Tamanho daria os dois ao oeste; CEP-5/bairro tem que separar.
 */
function setupPinheirosDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-pin-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = ['1@ZZ@Sao Paulo@@1@M@@S Paulo@9550308'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));

	var bai = [
		'10@ZZ@1@Pinheiros@Pinheiros',
		'11@ZZ@1@Vila Iolanda II@Vl Iolanda II'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	var WEST_LAT = A_LAT, WEST_LNG = A_LNG;
	var EAST_LAT = A_LAT, EAST_LNG = A_LNG + 0.08;

	var log = [
		'500@ZZ@1@10@@Alfa Pinheiros@@05422001@Rua@S@R Alfa Pinheiros',
		'501@ZZ@1@10@@Vizinha Pin Um@@05422010@Rua@S@R Vizinha Pin Um',
		'502@ZZ@1@10@@Vizinha Pin Dois@@05422020@Rua@S@R Vizinha Pin Dois',
		'609712@ZZ@1@10@@dos Pinheiros@@05422030@Rua@S@R dos Pinheiros',
		'510@ZZ@1@11@@Alfa Iolanda@@08473001@Rua@S@R Alfa Iolanda',
		'511@ZZ@1@11@@Vizinha Io Um@@08473010@Rua@S@R Vizinha Io Um',
		'512@ZZ@1@11@@Vizinha Io Dois@@08473020@Rua@S@R Vizinha Io Dois',
		'623610@ZZ@1@11@@dos Pinheiros@@08473765@Rua@S@R dos Pinheiros'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var ways = [
		osmRow(1, 'Rua Alfa Pinheiros', 'rua alfa pinheiros', 'residential', WEST_LAT, WEST_LNG),
		osmRow(2, 'Rua Vizinha Pin Um', 'rua vizinha pin um', 'residential',
			WEST_LAT - 0.001, WEST_LNG),
		osmRow(3, 'Rua Vizinha Pin Dois', 'rua vizinha pin dois', 'residential',
			WEST_LAT + 0.001, WEST_LNG - 0.001),
		osmRow(4, 'Rua dos Pinheiros', 'rua dos pinheiros', 'residential',
			WEST_LAT, WEST_LNG + 0.0003, 40),
		osmRow(5, 'Rua Alfa Iolanda', 'rua alfa iolanda', 'residential', EAST_LAT, EAST_LNG),
		osmRow(6, 'Rua Vizinha Io Um', 'rua vizinha io um', 'residential',
			EAST_LAT - 0.001, EAST_LNG + 0.001),
		osmRow(7, 'Rua Vizinha Io Dois', 'rua vizinha io dois', 'residential',
			EAST_LAT + 0.0005, EAST_LNG - 0.001),
		osmRow(8, 'Rua dos Pinheiros', 'rua dos pinheiros', 'residential',
			EAST_LAT, EAST_LNG - 0.0003, 4)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return {
		base: base, dne: dne, osm: osm, out: out,
		WEST_LAT: WEST_LAT, EAST_LAT: EAST_LAT
	};
}

test('dne-geo-join: CEP/bairro vencem tamanho no homônimo do mesmo município (Pinheiros)', async function (t) {
	var d = setupPinheirosDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');

	assert.equal(row['609712'][20], 'ok');
	assert.ok(Math.abs(Number(row['609712'][14]) - d.WEST_LAT) < 0.01,
		'Pinheiros (05422) deve ficar no oeste, veio lat=' + row['609712'][14]);
	assert.equal(row['623610'][20], 'ok');
	assert.ok(Math.abs(Number(row['623610'][14]) - d.EAST_LAT) < 0.01,
		'Vila Iolanda (08473) deve ficar no leste, veio lat=' + row['623610'][14]
		+ ' (tamanho teria dado o oeste)');
	assert.ok(rel.geo_status.ok >= 8);
});


/**
 * Caso Taipas: DNE tem Rua dos Pinheiros num CEP ao norte; OSM só tem a via
 * famosa no oeste. Vizinhas 02987 existem. Tem que virar ambiguo (longe_do_cep),
 * não ok na coordenada errada.
 */
function setupTaipasDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-tai-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = ['1@ZZ@Sao Paulo@@1@M@@S Paulo@9550308'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));

	var bai = [
		'10@ZZ@1@Pinheiros@Pinheiros',
		'20@ZZ@1@Parque Taipas@Pq Taipas'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	var WEST_LAT = A_LAT, WEST_LNG = A_LNG;
	var NORTH_LAT = A_LAT + 0.10, NORTH_LNG = A_LNG;

	var log = [
		'500@ZZ@1@10@@Alfa Pinheiros@@05422001@Rua@S@R Alfa Pinheiros',
		'501@ZZ@1@10@@Vizinha Pin Um@@05422010@Rua@S@R Vizinha Pin Um',
		'609712@ZZ@1@10@@dos Pinheiros@@05422030@Rua@S@R dos Pinheiros',
		'520@ZZ@1@20@@Alfa Taipas@@02987001@Rua@S@R Alfa Taipas',
		'521@ZZ@1@20@@Vizinha Tai Um@@02987010@Rua@S@R Vizinha Tai Um',
		'522@ZZ@1@20@@Vizinha Tai Dois@@02987020@Rua@S@R Vizinha Tai Dois',
		'917871@ZZ@1@20@@dos Pinheiros@@02987104@Rua@S@R dos Pinheiros'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var ways = [
		osmRow(1, 'Rua Alfa Pinheiros', 'rua alfa pinheiros', 'residential', WEST_LAT, WEST_LNG),
		osmRow(2, 'Rua Vizinha Pin Um', 'rua vizinha pin um', 'residential',
			WEST_LAT - 0.001, WEST_LNG),
		osmRow(3, 'Rua dos Pinheiros', 'rua dos pinheiros', 'residential',
			WEST_LAT, WEST_LNG + 0.0003, 40),
		osmRow(4, 'Rua Alfa Taipas', 'rua alfa taipas', 'residential', NORTH_LAT, NORTH_LNG),
		osmRow(5, 'Rua Vizinha Tai Um', 'rua vizinha tai um', 'residential',
			NORTH_LAT - 0.001, NORTH_LNG),
		osmRow(6, 'Rua Vizinha Tai Dois', 'rua vizinha tai dois', 'residential',
			NORTH_LAT + 0.001, NORTH_LNG - 0.001)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return {
		base: base, dne: dne, osm: osm, out: out,
		WEST_LAT: WEST_LAT, NORTH_LAT: NORTH_LAT
	};
}

test('dne-geo-join: recusa homônimo único longe do CEP (Taipas)', async function (t) {
	var d = setupTaipasDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');

	assert.equal(row['609712'][20], 'ok', 'Pinheiros verdadeiro continua ok');
	assert.ok(Math.abs(Number(row['609712'][14]) - d.WEST_LAT) < 0.01);
	assert.equal(row['917871'][20], 'ambiguo', 'Taipas não herda a via famosa');
	assert.equal(row['917871'][14], '', 'sem coordenada');
		assert.ok(((rel.ambiguo_por_motivo || {}).longe_do_cep || 0) >= 1
		|| ((rel.ambiguo_por_motivo || {}).longe_do_bairro || 0) >= 1
		|| (rel.revogados_longe_vizinho || 0) >= 1,
		JSON.stringify(rel.ambiguo_por_motivo) + ' revogados=' + rel.revogados_longe_vizinho);
	assert.equal(row['520'][20], 'ok');
});

test('digitsCep5 e nearestDistKm', function () {
	assert.equal(join.digitsCep5('04775-120'), '04775');
	assert.equal(join.digitsCep5('04775120'), '04775');
	assert.equal(join.digitsCep5(''), '');
	var d = join.nearestDistKm(0, 0, [{ lat: 0, lng: 0.01 }, { lat: 1, lng: 1 }]);
	assert.ok(d < 2 && d > 0.5);
	assert.equal(join.nearestDistKm(0, 0, []), Infinity);
});

test('dne-geo-join: parseCli lê as opções', function () {
	var o = join.parseCli([
		'--dne=D:\\dne', '--osm=G:\\osm', '--out=G:\\out', '--uf=sp',
		'--cluster-cell=0.05', '--max-extent-km=20', '--footprint-dilate=2',
		'--envelope-tol-km=0.5', '--sem-envelope', '--sem-exclusao-cluster',
		'--vizinho-cep5-tol-km=0.8', '--vizinho-cep5-min=2', '--sem-vizinho-cep5',
		'--max-dist-vizinho-km=4', '--sem-max-dist-vizinho',
		'--sem-fuzzy',
		'--sem-validacao-poligono', '--mun-poly=D:\\mun.json', '--validacao-exemplos=5',
		'--quiet'
	]);
	assert.equal(o.dneDir, 'D:\\dne');
	assert.equal(o.osmDir, 'G:\\osm');
	assert.equal(o.outDir, 'G:\\out');
	assert.equal(o.uf, 'sp');
	assert.equal(o.clusterCell, 0.05);
	assert.equal(o.maxExtentKm, 20);
	assert.equal(o.footprintDilate, 2);
	assert.equal(o.envelopeTolKm, 0.5);
	assert.equal(o.semEnvelope, true);
	assert.equal(o.semExclusaoCluster, true);
	assert.equal(o.vizinhoCep5TolKm, 0.8);
	assert.equal(o.vizinhoCep5Min, 2);
	assert.equal(o.semVizinhoCep5, true);
	assert.equal(o.maxDistVizinhoKm, 4);
	assert.equal(o.semMaxDistVizinho, true);
	assert.equal(o.semFuzzy, true);
	assert.equal(o.semValidacaoPoligono, true);
	assert.equal(o.munPoly, 'D:\\mun.json');
	assert.equal(o.validacaoExemplos, 5);
	assert.equal(o.quiet, true);
});

/**
 * conectores: DNE sem "da" ↔ OSM com "da".
 * fuzzy: DNE San ↔ OSM Sao (dist=1), com âncoras no mesmo município.
 */
function setupConectoresFuzzyDirs() {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-cf-'));
	var dne = path.join(base, 'dne');
	var osm = path.join(base, 'osm');
	var out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);

	var loc = ['1@ZZ@Cidade A@@1@M@@Cid A@1234567'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc, 'latin1'));
	var bai = ['10@ZZ@1@Centro@Ctr'].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'), Buffer.from(bai, 'latin1'));

	var log = [
		'500@ZZ@1@10@@Alfa Unica@@11111000@Rua@S@R Alfa Unica',
		'501@ZZ@1@10@@Beta Unica@@11111001@Rua@S@R Beta Unica',
		// DNE omite "da"; OSM tem "da"
		'502@ZZ@1@10@@Arlindo Moraes Costa@@11111002@Estrada@S@Est Arlindo M Costa',
		// typo San/Sao — len≥10 no bare
		'503@ZZ@1@10@@San Felipe Neri@@11111003@Rua@S@R San Felipe Neri',
		// sem match fuzzy: nome curto
		'504@ZZ@1@10@@Ab@@11111004@Rua@S@R Ab'
	].join('\n');
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log, 'latin1'));

	var ways = [
		osmRow(1, 'Rua Alfa Unica', 'rua alfa unica', 'residential', A_LAT, A_LNG),
		osmRow(2, 'Rua Beta Unica', 'rua beta unica', 'residential', A_LAT - 0.001, A_LNG),
		osmRow(3, 'Estrada Arlindo Moraes da Costa', 'estrada arlindo moraes da costa',
			'residential', A_LAT - 0.002, A_LNG - 0.001),
		osmRow(4, 'Rua Sao Felipe Neri', 'rua sao felipe neri',
			'residential', A_LAT - 0.003, A_LNG + 0.001),
		// homônimo fuzzy longe — footprint tem que rejeitar
		osmRow(5, 'Rua Sao Felipe Neri', 'rua sao felipe neri',
			'residential', LONGE_LAT, LONGE_LNG, 40)
	].join('\n');
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways, 'utf8');

	return { base: base, dne: dne, osm: osm, out: out };
}

test('dne-geo-join: conectores e fuzzy dist=1 com footprint', async function (t) {
	var d = setupConectoresFuzzyDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');

	assert.equal(row['502'][20], 'ok');
	assert.equal(row['502'][21], 'conectores', 'Arlindo Moraes Costa ↔ … da Costa');
	assert.ok(Math.abs(Number(row['502'][14]) - A_LAT) < 0.01);

	assert.equal(row['503'][20], 'ok');
	assert.equal(row['503'][21], 'fuzzy', 'San Felipe Neri ↔ Sao Felipe Neri');
	assert.ok(Math.abs(Number(row['503'][14]) - A_LAT) < 0.01,
		'fuzzy deve pegar o cluster do município, não o de 150 km');

	assert.ok((rel.geo_regra.conectores || 0) >= 1);
	assert.ok((rel.geo_regra.fuzzy || 0) >= 1);
});

test('dne-geo-join: --sem-fuzzy não usa Levenshtein', async function (t) {
	var d = setupConectoresFuzzyDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		semFuzzy: true
	});
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['502'][20], 'ok', 'conectores continua');
	assert.equal(row['502'][21], 'conectores');
	assert.equal(row['503'][20], 'sem_nome_osm', 'San/Sao some sem fuzzy');
	assert.equal(rel.geo_regra.fuzzy || 0, 0);
});

test('dne-geo-join: coluna 26 traz as ways do cluster vencedor', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');
	var IDS = 25; // 0-based: coluna 26

	// Linha que casou: os ids são exatamente as ways do cluster escolhido.
	assert.equal(row['100'][20], 'ok');
	assert.equal(row['100'][IDS], '1', 'Alfa Unica → way 1');

	// Cluster com mais de uma way: ids em ordem numérica, sem repetição, e a
	// contagem bate com a coluna osm_ways (24).
	var comum = row['102'];
	assert.equal(comum[20], 'ok');
	var ids = comum[IDS].split('+');
	assert.equal(ids.length, Number(comum[23]), 'osm_way_ids bate com osm_ways');
	assert.deepEqual(ids.slice().sort(function (a, b) { return a - b; }), ids, 'ordem numérica');
	assert.equal(new Set(ids).size, ids.length, 'sem repetição');

	// Linha sem match não inventa ids.
	var semMatch = Object.keys(row).map(function (k) { return row[k]; })
		.find(function (r) { return r[20] !== 'ok'; });
	assert.ok(semMatch, 'há linha sem match no fixture');
	assert.equal(semMatch[IDS], '', 'geo_status != ok → coluna vazia');

	// Determinismo: rodar de novo dá o mesmo byte.
	var out2 = path.join(d.base, 'out2');
	await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: out2, uf: 'ZZ', quiet: true
	});
	assert.equal(
		fs.readFileSync(path.join(d.out, 'DNE_GEO_LOGRADOURO_ZZ.TXT'), 'utf8'),
		fs.readFileSync(path.join(out2, 'DNE_GEO_LOGRADOURO_ZZ.TXT'), 'utf8')
	);
});

test('dne-geo-join: ponto de addr:street não entra em osm_way_ids', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	// `OSM_ADDR_POINT_ZZ` só é consultado para nome que NENHUMA way tem — o ponto
	// vira candidato sem `id`, e um id que não resolve do outro lado seria pior
	// que coluna vazia.
	fs.writeFileSync(
		path.join(d.osm, 'OSM_ADDR_POINT_ZZ.TXT'),
		[9001, A_LAT, A_LNG, 'Rua Inexistente', 'rua inexistente', '10', '', '', '', ''].join('@') + '\n',
		'utf8'
	);
	await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true
	});
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['108'][20], 'ok', 'casou pelo ponto de numeração');
	assert.equal(row['108'][25], '', 'sem way, sem id');
});

// ------------------------------------------- validação por polígono municipal

/**
 * Malha sintética: `1234567` (Cidade A / Distrito B) é um quadrado de ~1 km em
 * volta de A, e `7654321` (Cidade C) fica a ~150 km — a linha 115, que casou no
 * cluster de A, tem que sair como fora do próprio município.
 */
function quadrado(latC, lngC, meio) {
	return [
		lngC - meio, latC - meio, lngC + meio, latC - meio,
		lngC + meio, latC + meio, lngC - meio, latC + meio,
		lngC - meio, latC - meio
	];
}

function escreverMalha(dir, municipios) {
	var p = path.join(dir, 'mun-poly-teste.json');
	fs.writeFileSync(p, JSON.stringify({
		fonte: 'sintética (teste)',
		baixado_em: '2026-08-21',
		licenca: 'teste',
		simplificacao: 'nenhuma',
		recorte: 'teste',
		municipios: municipios
	}), 'utf8');
	return p;
}

test('dne-geo-join: validação por polígono conta as ok fora do município', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var malha = escreverMalha(d.base, {
		'1234567': [quadrado(A_LAT - 0.002, A_LNG - 0.002, 0.005)],
		'7654321': [quadrado(LONGE_LAT, LONGE_LNG, 0.005)]
	});
	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		munPoly: malha, semFiltroPoligono: true
	});

	var v = rel.validacao_poligono;
	assert.equal(v.ok, rel.geo_status.ok, 'avalia toda linha ok');
	assert.equal(v.sem_poligono, 0, 'os dois municípios estão na malha');
	assert.equal(v.sem_ibge, 0);
	assert.equal(v.avaliados, rel.geo_status.ok);
	assert.equal(v.fora, 1, 'só a linha de Cidade C caiu fora');
	assert.deepEqual(v.fora_por_faixa, {
		ate_1km: 0, de_1_a_5km: 0, de_5_a_25km: 0, mais_de_25km: 1
	});
	assert.deepEqual(v.fora_por_municipio, { 'Cidade C': 1 });

	var ex = v.fora_exemplos[0];
	assert.equal(v.fora_exemplos.length, 1);
	assert.equal(ex.log_nu, '115');
	assert.equal(ex.cidade, 'Cidade C');
	assert.equal(ex.ibge, '7654321');
	assert.equal(ex.cep, '11111015');
	assert.ok(ex.km_fora > 140 && ex.km_fora < 160, 'km fora: ' + ex.km_fora);
	assert.equal(ex.nome, 'Rua Gama Unica');
	assert.equal(v.malha.municipios, 2);
});

test('dne-geo-join: município fora do recorte da malha é "não sei", não "fora"', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	// só `7654321` na malha: `1234567` fica sem polígono
	var malha = escreverMalha(d.base, { '7654321': [quadrado(LONGE_LAT, LONGE_LNG, 0.005)] });
	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		munPoly: malha, semFiltroPoligono: true
	});
	var v = rel.validacao_poligono;
	assert.equal(v.sem_poligono, v.ok - 1, 'só Cidade C tinha polígono');
	assert.equal(v.avaliados, 1);
	assert.equal(v.fora, 1);
});

test('dne-geo-join: sem malha o join roda igual e a validação sai de cena', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		munPoly: path.join(d.base, 'nao-existe.json')
	});
	assert.equal(rel.validacao_poligono, null);
	assert.ok(rel.geo_status.ok > 0, 'o join terminou normalmente');
});

test('dne-geo-join: --sem-validacao-poligono desliga a medição sem mexer no join', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var malha = escreverMalha(d.base, {
		'1234567': [quadrado(A_LAT - 0.002, A_LNG - 0.002, 0.005)],
		'7654321': [quadrado(LONGE_LAT, LONGE_LNG, 0.005)]
	});
	var com = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true, munPoly: malha
	});
	var saidaCom = fs.readFileSync(path.join(d.out, 'DNE_GEO_LOGRADOURO_ZZ.TXT'));

	var sem = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true, munPoly: malha,
		semValidacaoPoligono: true
	});
	var saidaSem = fs.readFileSync(path.join(d.out, 'DNE_GEO_LOGRADOURO_ZZ.TXT'));

	assert.equal(sem.validacao_poligono, null);
	// é medição, não filtro: nem geo_status nem a saída podem mudar
	assert.deepEqual(sem.geo_status, com.geo_status);
	assert.deepEqual(sem.geo_regra, com.geo_regra);
	assert.ok(saidaCom.equals(saidaSem), 'a saída é byte a byte a mesma');
});

test('dne-geo-join: --validacao-exemplos limita a amostra', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var malha = escreverMalha(d.base, { '1234567': [quadrado(LONGE_LAT, LONGE_LNG, 0.005)] });
	var rel = await join.run({
		dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true,
		munPoly: malha, validacaoExemplos: 3, semFiltroPoligono: true
	});
	var v = rel.validacao_poligono;
	assert.ok(v.fora > 3, 'há mais fora que a amostra: ' + v.fora);
	assert.equal(v.fora_exemplos.length, 3);
	// as piores primeiro, e o desempate é determinístico
	assert.ok(v.fora_exemplos[0].km_fora >= v.fora_exemplos[2].km_fora);
});

test('faixaBorda: as fronteiras de 1, 5 e 25 km', function () {
	assert.equal(join.faixaBorda(0), 'ate_1km');
	assert.equal(join.faixaBorda(0.999), 'ate_1km');
	assert.equal(join.faixaBorda(1), 'de_1_a_5km');
	assert.equal(join.faixaBorda(4.999), 'de_1_a_5km');
	assert.equal(join.faixaBorda(5), 'de_5_a_25km');
	assert.equal(join.faixaBorda(25), 'de_5_a_25km');
	assert.equal(join.faixaBorda(25.001), 'mais_de_25km');
	assert.equal(join.faixaBorda(1e9), 'mais_de_25km');
});

// ------------------------------- filtro do polígono e guardas de setor e sede
// Casos reais da limpeza de produção de 05/12/2026, com a malha e as sedes do
// repositório (mun-poly.json, mun-centro.json).

var SAO_PAULO = '3550308';
var RECIFE = '2611606';
var BH = { lat: -19.9275088, lng: -44.0916216 };
var PETROLINA = { lat: -9.39, lng: -40.50 };

/**
 * Fixture livre: `loc` e `log` em linhas do DNE (sem UF fixa: tudo vai para ZZ),
 * `ways` como [id, nome, lat, lng].
 */
function montar(loc, log, ways) {
	var base = fs.mkdtempSync(path.join(os.tmpdir(), 'dne-geo-poly-'));
	var dne = path.join(base, 'dne'), osm = path.join(base, 'osm'), out = path.join(base, 'out');
	fs.mkdirSync(dne);
	fs.mkdirSync(osm);
	fs.writeFileSync(path.join(dne, 'LOG_LOCALIDADE.TXT'), Buffer.from(loc.join('\n'), 'latin1'));
	fs.writeFileSync(path.join(dne, 'LOG_BAIRRO.TXT'),
		Buffer.from(['10@ZZ@1@Centro@Ctr', '11@ZZ@1@Outro@Out', '12@ZZ@2@Distrito@Dst'].join('\n'), 'latin1'));
	fs.writeFileSync(path.join(dne, 'LOG_LOGRADOURO_ZZ.TXT'), Buffer.from(log.join('\n'), 'latin1'));
	fs.writeFileSync(path.join(osm, 'OSM_LOGRADOURO_ZZ.TXT'), ways.map(function (w) {
		return osmRow(w[0], w[1], w[1].toLowerCase(), 'residential', w[2], w[3]);
	}).join('\n'), 'utf8');
	return { base: base, dne: dne, osm: osm, out: out };
}

function rodar(d, extra) {
	return join.run(Object.assign({ dneDir: d.dne, osmDir: d.osm, outDir: d.out, uf: 'ZZ', quiet: true }, extra || {}));
}

/** Capital paulista com três âncoras no Jardim Marajoara e o que vier em `log`/`ways`. */
function capitalPaulista(log, ways) {
	return montar(['1@ZZ@Sao Paulo@@1@M@@S Paulo@' + SAO_PAULO], [
		'1@ZZ@1@10@@Estoril@@04773090@Rua@S@R Estoril',
		'2@ZZ@1@10@@Marajoara Um@@04773091@Rua@S@R Marajoara Um',
		'3@ZZ@1@10@@Marajoara Dois@@04773092@Rua@S@R Marajoara Dois'
	].concat(log), [
		[1, 'Rua Estoril', -23.6650, -46.6950],
		[2, 'Rua Marajoara Um', -23.6660, -46.6960],
		[3, 'Rua Marajoara Dois', -23.6640, -46.6940]
	].concat(ways));
}

test('filtro do polígono: Rua A da capital paulista não casa com a Rua A de BH', async function (t) {
	// 986930 Rua A, 04877265: em produção estava em -19,93 / -44,09. A âncora
	// "Contorno Unica" (só existe em BH no OSM) é o que levava BH para a pegada.
	var d = capitalPaulista([
		'986930@ZZ@1@11@@A@@04877265@Rua@S@R A',
		'5@ZZ@1@11@@Contorno Unica@@04877266@Rua@S@R Contorno Unica'
	], [
		[10, 'Rua A', BH.lat, BH.lng],
		[11, 'Rua Contorno Unica', BH.lat + 0.001, BH.lng + 0.001]
	]);
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await rodar(d);
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['986930'][20], 'ambiguo');
	assert.equal(row['986930'][14], '', 'sem ponto');
	assert.equal(row['5'][20], 'ambiguo');
	assert.equal(rel.ambiguo_por_motivo.fora_do_municipio, 2);
	assert.equal(rel.filtro_poligono.ancoras_fora, 2, 'as duas de BH (Rua A também é nome único) não montam pegada');
	assert.equal(row['1'][20], 'ok', 'a rua da própria cidade continua casando');
	assert.equal(rel.validacao_poligono.fora, 0);
});

test('filtro do polígono: as duas Airton Sena da capital não herdam o ponto de BH', async function (t) {
	// 624819 (Zona Norte) e 734654 (Zona Leste): duas ruas, o único cluster
	// com esse nome no arquivo era o de BH, e as duas o herdavam.
	var d = capitalPaulista([
		'624819@ZZ@1@10@@Airton Sena@@02364015@Rua@S@R Airton Sena',
		'734654@ZZ@1@11@@Airton Sena@@08342000@Rua@S@R Airton Sena'
	], [[20, 'Rua Airton Sena', -19.9325721, -44.0991187]]);
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	await rodar(d);
	var row = readOut(d.out, 'ZZ');
	assert.equal(row['624819'][20], 'ambiguo');
	assert.equal(row['734654'][20], 'ambiguo');
});

/** Recife sem as próprias ways (o extract antigo as pôs na PB): só homônimos em Petrolina. */
function recifeSemWays() {
	var loc = ['1@ZZ@Recife@@1@M@@Recife@' + RECIFE, '2@ZZ@Distrito de Recife@@1@D@1@Dist@'];
	var nomes = ['Sol', 'Aurora', 'Imperial', 'Princesa Isabel'];
	var log = nomes.map(function (n, i) {
		return (50 + i) + '@ZZ@1@10@@' + n + '@@5001000' + i + '@Rua@S@R ' + n;
	});
	var ways = nomes.map(function (n, i) {
		return [50 + i, 'Rua ' + n, PETROLINA.lat + i * 0.001, PETROLINA.lng + i * 0.001];
	});
	return montar(loc, log, ways);
}

test('filtro do polígono: Recife não casa com os homônimos do sertão', async function (t) {
	var d = recifeSemWays();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	// o comportamento antigo: as âncoras do sertão montam a pegada de Recife lá,
	// e as vizinhas do CEP estão tão erradas quanto a rua (a 5g não vê)
	var antes = await rodar(d, { semFiltroPoligono: true, sedeKm: 0 });
	assert.equal(antes.geo_status.ok, 4, 'sem o filtro, as 4 casam a ~630 km');

	var depois = await rodar(d);
	assert.equal(depois.geo_status.ok || 0, 0);
	assert.equal(depois.ambiguo_por_motivo.fora_do_municipio, 4);
	assert.equal(depois.filtro_poligono.ancoras_fora, 4);
});

test('guarda da sede: Recife no sertão sai sem ponto; o distrito não entra na regra', async function (t) {
	var d = recifeSemWays();
	// distrito com a mesma distância: fica de fora, como na limpeza de produção
	fs.appendFileSync(path.join(d.dne, 'LOG_LOGRADOURO_ZZ.TXT'),
		Buffer.from('\n60@ZZ@2@12@@Distrital@@56000000@Rua@S@R Distrital', 'latin1'));
	fs.appendFileSync(path.join(d.osm, 'OSM_LOGRADOURO_ZZ.TXT'),
		'\n' + osmRow(60, 'Rua Distrital', 'rua distrital', 'residential', PETROLINA.lat, PETROLINA.lng + 0.01));
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var rel = await rodar(d, { semFiltroPoligono: true });
	var row = readOut(d.out, 'ZZ');
	assert.equal(rel.revogados_longe_sede, 4);
	assert.equal(row['50'][20], 'ambiguo');
	assert.equal(row['60'][20], 'ok', 'distrito: a sede não vale');
});

test('filtro do polígono: via de divisa a menos de 2 km continua casando', async function (t) {
	var d = setupDirs();
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });
	// Cidade A num quadrado de ~110 m em volta de Alfa Unica; a Rua Comum de
	// perto fica ~150 m para fora da divisa, e a de longe a 150 km
	var malha = escreverMalha(d.base, {
		'1234567': [quadrado(A_LAT, A_LNG, 0.001)],
		'7654321': [quadrado(LONGE_LAT, LONGE_LNG, 0.005)]
	});

	await rodar(d, { munPoly: malha });
	assert.equal(readOut(d.out, 'ZZ')['102'][20], 'ok', 'com a folga de 2 km');
	assert.equal(readOut(d.out, 'ZZ')['102'][14], (A_LAT - 0.002).toFixed(7), 'o cluster de perto');

	await rodar(d, { munPoly: malha, poligonoFolgaKm: 0 });
	assert.equal(readOut(d.out, 'ZZ')['102'][20], 'ambiguo', 'sem folga, a divisa recusa');
});

test('guarda do setor: homônimo a 30 km do centro do setor perde o ponto', async function (t) {
	// Município sem polígono nem sede (código fictício): só o setor decide.
	// "Longe Setor" é âncora de si mesma (nome único), então passa pela pegada.
	var d = montar(['1@ZZ@Cidade@@1@M@@Cid@9999991'], [
		'1@ZZ@1@10@@Um@@11111001@Rua@S@R Um',
		'2@ZZ@1@10@@Dois@@11111002@Rua@S@R Dois',
		'3@ZZ@1@10@@Tres@@11111003@Rua@S@R Tres',
		'4@ZZ@1@11@@Longe Setor@@11111050@Rua@S@R Longe Setor'
	], [
		[1, 'Rua Um', A_LAT, A_LNG],
		[2, 'Rua Dois', A_LAT - 0.001, A_LNG],
		[3, 'Rua Tres', A_LAT, A_LNG - 0.001],
		[4, 'Rua Longe Setor', A_LAT - 0.27, A_LNG]
	]);
	t.after(function () { fs.rmSync(d.base, { recursive: true, force: true }); });

	var sem = await rodar(d, { semMaxDistVizinho: true, setorKm: 0 });
	assert.equal(sem.geo_status.ok, 4);

	var com = await rodar(d, { semMaxDistVizinho: true });
	var row = readOut(d.out, 'ZZ');
	assert.equal(com.revogados_longe_setor, 1);
	assert.equal(row['4'][20], 'ambiguo');
	assert.equal(row['1'][20], 'ok');
});

test('dne-geo-join: parseCli lê as opções do filtro e das guardas', function () {
	var o = join.parseCli(['--sem-filtro-poligono', '--poligono-folga-km=1.5', '--setor-km=20', '--sede-km=0']);
	assert.equal(o.semFiltroPoligono, true);
	assert.equal(o.poligonoFolgaKm, 1.5);
	assert.equal(o.setorKm, 20);
	assert.equal(o.sedeKm, 0);
});
