'use strict';

var test = require('node:test');
var assert = require('node:assert/strict');
var mun = require('../mun-poly');
var medir = require('../scripts/medir-join');

var SAO_PAULO = '3550308';
var VITORIA = '3205309';
var CAMPO_GRANDE = '5002704';

test.beforeEach(function () { mun.usarArquivo(null); });

test('centroDoMunicipio: centróide do IBGE, sem a ilha oceânica de Vitória', function () {
	var vit = mun.centroDoMunicipio(VITORIA);
	// o polígono de Vitória inclui Trindade (lng ≈ -29); o centróide do IBGE não
	assert.ok(vit.lng < -40 && vit.lng > -40.5, 'lng de Vitória: ' + vit.lng);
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

test('medirLinhas: Campo Grande dentro do polígono é longe do centróide, mas não "fora"', function () {
	// o centróide do IBGE de Campo Grande fica a ~65 km da cidade
	var r = medir.medirLinhas([{
		log_nu: '1', uf: 'MS', loc_nu: '1', cidade: 'Campo Grande', ibge: CAMPO_GRANDE,
		cep: '79002000', nome: 'Rua 14 de Julho', lat: -20.4627, lng: -54.6156, regra: 'exato'
	}], { sedeKm: 60, setorKm: 15 });
	assert.equal(r.totais.fora, 0);
	assert.equal(r.totais.longe_sede, 1);
	assert.equal(r.totais.longe_sede_e_fora, 0);
});

test('centroPrincipal: o aglomerado da maioria, não a média puxada pelo intruso', function () {
	var pts = [
		{ lat: -8.05, lng: -34.90 }, { lat: -8.06, lng: -34.91 }, { lat: -8.04, lng: -34.89 },
		{ lat: -9.39, lng: -40.50 } // Petrolina
	];
	var c = medir.centroPrincipal(pts, 15);
	assert.ok(Math.abs(c.lat + 8.05) < 0.02 && Math.abs(c.lng + 34.90) < 0.02, JSON.stringify(c));
	assert.equal(medir.centroPrincipal(pts.slice(0, 2), 15), null, 'menos de 3 pontos: sem principal');
});
