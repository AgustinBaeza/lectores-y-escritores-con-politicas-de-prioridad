import argparse
import csv
import os
import re
import statistics
import subprocess
from pathlib import Path

BASE = Path(__file__).resolve().parent
CASOS = [(1,1,20,500,500), (6,2,100,200,500), (2,6,100,500,200),
         (8,8,100,0,0), (8,1,200,1000,100)]
VARIANTES = [('cond','lectores'), ('cond','escritores'), ('cond','fifo'), ('atomic','escritores')]
METRICAS = ['pared_ms','cpu_ms','espera_lec_prom_us','espera_lec_max_us',
            'espera_esc_prom_us','espera_esc_max_us','max_lectoras_simultaneas','ocupado','esperando','cas']
CONFIG = ['caso','modo','politica','L','E','K','dur_lec_us','dur_esc_us']
CAMPOS = CONFIG + ['repeticion','operaciones','version_final','doble_version_final',
                   'inconsistencias','violaciones','correcto','politica_ok','evidencia','traza'] + METRICAS + ['codigo_salida','prueba_ok']


def guardar(ruta, campos, filas):
    with ruta.open('w', newline='', encoding='utf-8') as f:
        w = csv.DictWriter(f, fieldnames=campos)
        w.writeheader()
        w.writerows(filas)


def ejecutar(etapa, caso, modo, pol, rep, config, salida):
    L,E,K,dl,de = config
    nombre = f'{caso}_{modo}_{pol}_{rep}'
    env = os.environ.copy()
    env.pop('RW_TRAZA_ARCHIVO', None)
    ruta = salida / 'trazas' / f'{nombre}.csv'
    if etapa == 'E1' and modo == 'cond':
        ruta.unlink(missing_ok=True)
        env['RW_TRAZA_ARCHIVO'] = str(ruta)
    cmd = [str(BASE/'rw'), modo, pol, *map(str,config)]
    if etapa == 'E2':
        cmd.append('notraza')
    p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=120)
    (salida/'logs'/f'{etapa}_{nombre}.txt').write_text(' '.join(cmd)+'\n'+p.stdout+p.stderr, encoding='utf-8')
    datos = dict(re.findall(r'([a-zA-Z_]+)=([^\s]+)', p.stdout))
    fila = dict(zip(CONFIG, (caso,modo,pol,*config)))
    fila.update(repeticion=rep, codigo_salida=p.returncode)
    fila.update({k: datos[k] for k in CAMPOS if k in datos and k not in fila})
    ok = (p.returncode == 0 and datos.get('correcto') == 'SI' and
          datos.get('version_final') == str(E*K) and datos.get('doble_version_final') == str(2*E*K) and
          datos.get('operaciones') == str((L+E)*K) and datos.get('inconsistencias') == '0' and
          datos.get('violaciones') == '0' and all(k in datos for k in METRICAS[:7]))
    if modo == 'atomic':
        ok = ok and all(k in datos for k in METRICAS[7:])
    elif etapa == 'E1':
        ok = ok and datos.get('politica_ok') == 'SI' and 'evidencia' in datos and ruta.exists()
        if ruta.exists():
            with ruta.open(newline='') as f:
                ok = ok and sum(1 for _ in csv.DictReader(f)) == 3*(L+E)*K
    else:
        ok = ok and datos.get('traza') == 'DESACTIVADA' and 'politica_ok' not in datos
    fila['prueba_ok'] = 'SI' if ok else 'NO'
    return fila


def resumir(etapa, filas, salida):
    grupos = {}
    for f in filas:
        grupos.setdefault((f['caso'],f['modo'],f['politica']), []).append(f)
    resumen = []
    for grupo in grupos.values():
        validas = [f for f in grupo if f['prueba_ok'] == 'SI']
        r = {k: grupo[0][k] for k in CONFIG}
        r.update(ejecuciones=len(grupo), exitosas=len(validas))
        campos = METRICAS if etapa == 'E2' else ['max_lectoras_simultaneas','evidencia','ocupado','esperando','cas']
        for k in campos:
            vals = [float(f[k]) for f in validas if k in f]
            r[k+'_media'] = round(statistics.mean(vals),6) if vals else ''
        if etapa == 'E1':
            r['ejecuciones_con_evidencia'] = sum(float(f.get('evidencia', f.get('esperando',0))) > 0 for f in validas)
        resumen.append(r)
    guardar(salida/f'{etapa}_resumen.csv', list(resumen[0]), resumen)


def fragmentos(salida):
    # Elegir fragmentos reales, conservando los indices y el orden original.
    mejores = {}
    for ruta in sorted((salida/'trazas').glob('*.csv')):
        pol = ruta.stem.split('_')[2]
        with ruta.open(newline='') as f:
            eventos = list(csv.DictReader(f))
        pendientes, activas, candidatos = {}, {}, {}
        for i,a in enumerate(eventos):
            h,tipo,accion = a['hebra'],a['tipo'],a['accion']
            if accion == 'Pide':
                if pol == 'escritores' and tipo == 'Lectora':
                    escritores = [j for t,j in pendientes.values() if t == 'Escritora']
                    if escritores:
                        candidatos[h] = max(escritores)
                pendientes[h] = (tipo,i)
            elif accion == 'Entra':
                _,pide = pendientes.pop(h)
                inicio = None
                if pol == 'lectores' and tipo == 'Lectora':
                    escritores = [j for t,j in pendientes.values() if t == 'Escritora']
                    if escritores:
                        inicio = min(pide,max(escritores))
                elif pol == 'fifo' and tipo == 'Lectora':
                    lectores = [j for t,j in activas.values() if t == 'Lectora']
                    if lectores:
                        inicio = min(pide,max(lectores))
                elif pol == 'escritores' and h in candidatos:
                    inicio = candidatos.pop(h)
                if inicio is not None:
                    n = i-inicio+1
                    if pol not in mejores or n < mejores[pol][0]:
                        mejores[pol] = (n,ruta.name,eventos[inicio:i+1])
                activas[h] = (tipo,i)
            else:
                activas.pop(h)
    with (salida/'E1_fragmentos.txt').open('w', encoding='utf-8') as f:
        for pol in ['lectores','escritores','fifo']:
            f.write(f'\nPolitica: {pol}\n')
            if pol not in mejores:
                f.write('No se encontro evidencia.\n')
                continue
            _,nombre,eventos = mejores[pol]
            f.write(f'Traza: {nombre}\nanotacion,hebra,tipo,accion,turno\n')
            for a in eventos:
                f.write(','.join(a.values())+'\n')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('etapa', choices=['E1','E2','todo'], nargs='?', default='todo')
    parser.add_argument('--salida', type=Path, default=BASE/'resultados')
    args = parser.parse_args()
    salida = args.salida.resolve()
    for nombre in ['logs','trazas']:
        (salida/nombre).mkdir(parents=True, exist_ok=True)
    subprocess.run(['make'], cwd=BASE, check=True)
    todo_ok = True
    for etapa in (['E1','E2'] if args.etapa == 'todo' else [args.etapa]):
        filas = []
        variantes = VARIANTES if etapa == 'E1' else [('cond','escritores'),('atomic','escritores')]
        for caso,config in enumerate(CASOS,1):
            if etapa == 'E2' and caso == 4:
                config = (8,8,10000,0,0)
            for rep in range(1,6):
                for modo,pol in variantes:
                    f = ejecutar(etapa,caso,modo,pol,rep,config,salida)
                    filas.append(f)
                    todo_ok &= f['prueba_ok'] == 'SI'
            guardar(salida/f'{etapa}_ejecuciones.csv', CAMPOS, filas)
            resumir(etapa,filas,salida)
            print(f'{etapa}: caso {caso} completado ({len(filas)} ejecuciones)', flush=True)
        if etapa == 'E1' and all(f['prueba_ok'] == 'SI' for f in filas):
            fragmentos(salida)
    return 0 if todo_ok else 1


if __name__ == '__main__':
    raise SystemExit(main())