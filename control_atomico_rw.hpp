// Parte II (R8, R9, R10): prioridad de escritores con atomicos y CAS.
#pragma once
#include <atomic>
#include <cstdint>
#include <vector>

#include "control_rw.hpp"

// Intentos de admision fallidos, separados por causa (R10).
struct FallosAtomico {
    long ocupado = 0;     // escritora activa o, para una escritora, lectoras activas
    long esperando = 0;   // solo lectoras: hay escritoras esperando
    long cas = 0;         // CAS fallido (otra hebra cambio la palabra o fallo espurio)
};

class ControlAtomicoRW : public ControlRW {
public:
    // n_hebras = L + E. Cada hebra usa la posicion id_hebra del vector de fallos.
    explicit ControlAtomicoRW(int n_hebras);

    void entrar_lectura() override;
    void salir_lectura() override;
    void entrar_escritura() override;
    void salir_escritura() override;

    // Llamar solo despues de los join(): suma los contadores de todas las hebras.
    FallosAtomico obtener_fallos() const;

private:
    // Formato de la palabra de estado (64 bits):
    //   bits  0..15 : lectoras activas      (max 1000 < 65536)
    //   bit   16    : escritora activa      (0 o 1)
    //   bits 32..47 : escritoras esperando  (max E <= 999 < 65536)
    //   resto       : sin usar (0)
    // Con L+E <= 1000 ningun campo desborda ni invade al vecino.
    static constexpr std::uint64_t LECT_MASK    = 0xFFFFull;
    static constexpr std::uint64_t ESC_ACTIVA   = 1ull << 16;
    static constexpr int           ESP_SHIFT    = 32;
    static constexpr std::uint64_t ESP_UNIDAD   = 1ull << ESP_SHIFT;
    static constexpr std::uint64_t ESP_MASK     = 0xFFFFull << ESP_SHIFT;

    static_assert(std::atomic<std::uint64_t>::is_always_lock_free,
                  "la palabra de estado no debe usar un candado interno");

    struct alignas(64) FallosHebra { FallosAtomico f; };  // evita falso compartimiento

    std::atomic<std::uint64_t> estado{0};
    std::vector<FallosHebra> fallos;
};
