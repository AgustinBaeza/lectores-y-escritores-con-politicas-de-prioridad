#include "control_atomico_rw.hpp"
#include <cassert>
#include <thread>

ControlAtomicoRW::ControlAtomicoRW(int n_hebras) : fallos(n_hebras) {}

void ControlAtomicoRW::entrar_lectura() {
    assert(id_hebra >= 0 && id_hebra < (int)fallos.size());
    FallosAtomico& f = fallos[id_hebra].f;
    for (;;) {
        std::uint64_t esperado = estado.load();
        // Una lectora entra solo si no hay escritora activa NI escritoras esperando.
        if (esperado & ESC_ACTIVA) { f.ocupado++; std::this_thread::yield(); continue; }
        if (esperado & ESP_MASK)   { f.esperando++; std::this_thread::yield(); continue; }
        // Punto de decision atomico: la condicion y el cambio se refieren a la misma palabra.
        if (estado.compare_exchange_weak(esperado, esperado + 1)) return;
        f.cas++;
    }
}

void ControlAtomicoRW::salir_lectura() {
    estado.fetch_sub(1);
}

void ControlAtomicoRW::entrar_escritura() {
    assert(id_hebra >= 0 && id_hebra < (int)fallos.size());
    FallosAtomico& f = fallos[id_hebra].f;
    // Queda registrada como esperando ANTES de reintentar: desde aqui no entran lectoras nuevas.
    estado.fetch_add(ESP_UNIDAD);
    for (;;) {
        std::uint64_t esperado = estado.load();
        if ((esperado & ESC_ACTIVA) || (esperado & LECT_MASK)) {
            f.ocupado++; std::this_thread::yield(); continue;
        }
        // Un solo CAS: deja de estar esperando y pasa a activa.
        std::uint64_t nuevo = (esperado - ESP_UNIDAD) | ESC_ACTIVA;
        if (estado.compare_exchange_weak(esperado, nuevo)) return;
        f.cas++;
    }
}

void ControlAtomicoRW::salir_escritura() {
    estado.fetch_sub(ESC_ACTIVA);
}

FallosAtomico ControlAtomicoRW::obtener_fallos() const {
    FallosAtomico t;
    for (const auto& h : fallos) {
        t.ocupado += h.f.ocupado; t.esperando += h.f.esperando; t.cas += h.f.cas;
    }
    return t;
}
