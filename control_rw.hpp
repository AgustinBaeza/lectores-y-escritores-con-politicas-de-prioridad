// Interfaz comun de las dos implementaciones (monitor y version atomica).
#pragma once

// Identificador logico de la hebra (0..L+E-1). Se define en rw.cpp (R6).
extern thread_local int id_hebra;

class ControlRW {
public:
    virtual ~ControlRW() = default;
    virtual void entrar_lectura() = 0;
    virtual void salir_lectura() = 0;
    virtual void entrar_escritura() = 0;
    virtual void salir_escritura() = 0;
};
