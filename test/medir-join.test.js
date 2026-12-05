'use strict';

var test = require('node:test');
var assert = require('node:assert/strict');
var mun = require('../mun-poly');
var medir = require('../scripts/medir-join');

var SAO_PAULO = '3550308';
var VITORIA = '3205309';
var CAMPO_GRANDE = '5002704';

test.beforeEach(function () { mun.usarArquivo(null); });

test('centroDoMunicipio: a sede, não o centróide do polígono', function () {
	var vit = mun.centroDoMunicipio(VITORIA);
	// o polígono de Vitória inclui Trindade (lng ≈ -29); a sede não
	assert.ok(vit.lng < -40 && vit.lng > -40.5, 'lng de Vitória: ' + vit.lng);
	// o centróide do polígono de Campo Grande fica ~65 km a SE; a sede é a cidade
	var cg = mun.centroDoMunicipio(CAMPO_GRANDE);
	assert.ok(Math.abs(cg.lat + 20.45) < 0.05 && Math.abs(cg.lng + 54.62) < 0.05, JSON.stringify(cg));
	assert.equal(mun.centroDoMunicipio('0000000'), null);
});

test('medirLinhas: rua de SP em BH sai fora do polígono, longe da sede e do setor', function () {
	var base = { uf: 'SP', loc_nu: '9668', cidade: 'São Paulo', ibge: SAO_PAULO, regra: 'exato' };
	function rua(log, cep, lat, lng) {
		return Object.assign({ log_nu: log, cep: cep, nome: 'Rua ' + log, lat: lat, lng: lng }, base);
	}
	var rows = [
		rua('1', '04877001', -23.76, -46.69),
		rua('2', '04877002', -23.77, -46.70),
		rua('3', '04877003', -23.76, -46.70),
		// 986930 Rua A, 04877265, gravada em Belo Horizonte
		rua('986930', '04877265', -19.9275088, -44.0916216)
	];
	var r = medir.medirLinhas(rows, { sedeKm: 60, setorKm: 15 });
	assert.equal(r.totais.ok, 4);
	assert.equal(r.totais.fora, 1);
	assert.equal(r.totais.longe_sede_e_fora, 1);
	assert.equal(r.totais.longe_setor, 1);
	assert.deepEqual(r.marcadas.map(function (m) { return m[0]; }), ['986930']);
});

test('medirLinhas: longe da sede só conta na localidade que é o próprio município', function () {
	var distrito = {
		log_nu: '1', uf: 'MS', loc_nu: '99', cidade: 'Distrito', ibge: CAMPO_GRANDE,
		cep: '79000000', nome: 'Rua X', lat: -21.2, lng: -54.0, regra: 'exato'
	};
	var semDne = medir.medirLinhas([Object.assign({}, distrito)], { sedeKm: 60, setorKm: 15 });
	assert.equal(semDne.totais.longe_sede, 1);
	var comDne = medir.medirLinhas([Object.assign({}, distrito)],
		{ sedeKm: 60, setorKm: 15, municipios: new Set(['1']) });
	assert.equal(comDne.totais.longe_sede, 0, 'distrito fica de fora, como em produção');
});

test('centroPrincipal: a célula de 0,1° mais cheia, como na limpeza de produção', function () {
	var pts = [
		{ lat: -8.05, lng: -34.90 }, { lat: -8.06, lng: -34.91 }, { lat: -8.04, lng: -34.89 },
		{ lat: -9.39, lng: -40.50 } // Petrolina
	];
	var c = medir.centroPrincipal(pts);
	assert.ok(Math.abs(c.lat + 8.05) < 0.02 && Math.abs(c.lng + 34.90) < 0.02, JSON.stringify(c));
	assert.equal(medir.centroPrincipal([pts[0], pts[3]]), null, 'sem célula de 2 ruas: sem centro');
});
