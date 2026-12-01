Tarea 2 - Sistemas Operativos 2026 - Grupo 15
Lectores y escritores con politicas de prioridad
 
Requisitos: Linux, g++ con C++17, make y Python 3 (solo para las pruebas.py).
 
COMPILAR
    make
 
EJECUTAR
    ./rw <modo> <politica> <L> <E> <K> <dur_lec_us> <dur_esc_us> [notraza]
 
    modo:     cond (monitor) o atomic (atomicos y CAS)
    politica: lectores, escritores o fifo (atomic solo acepta escritores)
    notraza:  opcional, desactiva la traza de admision
 
Ejemplos:
    ./rw cond escritores 6 2 100 200 500
    ./rw atomic escritores 6 2 100 200 500
    ./rw cond escritores 6 2 100 200 500 notraza
 
Para guardar la traza en un CSV (solo modo cond con traza):
    RW_TRAZA_ARCHIVO=traza.csv ./rw cond fifo 6 2 100 200 500
 
REPRODUCIR E1 Y E2
    python3 pruebas.py            (E1 y E2)
    python3 pruebas.py E1         (solo E1)
    python3 pruebas.py E2         (solo E2)
 
Los resultados se guardan en resultados/ y sobrescriben los existentes.