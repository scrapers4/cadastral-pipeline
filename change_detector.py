#!/usr/bin/env python3
"""
Detector de Cambios entre GDB
Compara el GDB nuevo con el anterior y genera batches solo con los cambios
"""

import os
import sys
import json
import hashlib
import shutil
from pathlib import Path
from datetime import datetime
import geopandas as gpd
import pandas as pd
import fiona
from typing import Dict, Set, Tuple
import pickle

class ChangeDetector:
    def __init__(self, 
                 old_gdb_path: Path,
                 new_gdb_path: Path,
                 output_dir: Path = Path('./change_batches'),
                 cache_dir: Path = Path('./cache')):
        """
        Inicializa el detector de cambios
        
        Args:
            old_gdb_path: Path al GDB anterior (o None si es primera vez)
            new_gdb_path: Path al GDB nuevo descargado
            output_dir: Directorio para guardar los batches de cambios
            cache_dir: Directorio para cache de hashes
        """
        self.old_gdb_path = old_gdb_path
        self.new_gdb_path = new_gdb_path
        self.output_dir = output_dir
        self.cache_dir = cache_dir
        
        # Crear directorios
        self.output_dir.mkdir(exist_ok=True)
        self.cache_dir.mkdir(exist_ok=True)
        
        # Estadísticas
        self.stats = {
            'total_old': 0,
            'total_new': 0,
            'added': 0,
            'modified': 0,
            'deleted': 0,
            'unchanged': 0
        }
        
        # Configuración
        self.chunk_size = 25000
        self.hash_fields = ['PARCEL_NO', 'OWNER_NAME', 'SITE_ADDR', 'ACRES_CALC']
    
    def calculate_hash(self, row: dict) -> str:
        """
        Calcula hash MD5 de un registro
        
        Args:
            row: Registro del GDB
            
        Returns:
            Hash MD5 del registro
        """
        # Crear string con campos relevantes
        hash_data = {
            field: str(row.get(field, '')) 
            for field in self.hash_fields
        }
        
        # Agregar geometría simplificada
        if 'geometry' in row and row['geometry'] is not None:
            # Usar WKT truncado para el hash
            geom_wkt = str(row['geometry'])[:200]
            hash_data['geometry'] = geom_wkt
        
        # Crear hash
        hash_string = json.dumps(hash_data, sort_keys=True)
        return hashlib.md5(hash_string.encode()).hexdigest()
    
    def load_or_create_hash_index(self, gdb_path: Path, cache_name: str) -> Dict[str, str]:
        """
        Carga o crea un índice de hashes para un GDB
        
        Args:
            gdb_path: Path al GDB
            cache_name: Nombre del cache
            
        Returns:
            Dict con parcel_no -> hash
        """
        cache_file = self.cache_dir / f"{cache_name}_hashes.pkl"
        
        # Intentar cargar de cache
        if cache_file.exists():
            print(f"📂 Cargando índice de cache: {cache_file}")
            try:
                with open(cache_file, 'rb') as f:
                    return pickle.load(f)
            except:
                print("⚠️  Cache corrupto, regenerando...")
        
        # Crear nuevo índice
        print(f"🔨 Creando índice de hashes para: {gdb_path.name}")
        
        if not gdb_path.exists():
            print(f"⚠️  GDB no existe: {gdb_path}")
            return {}
        
        # Obtener información del GDB
        layers = fiona.listlayers(str(gdb_path))
        if not layers:
            print("❌ No se encontraron capas en el GDB")
            return {}
        
        layer_name = layers[0]
        
        # Procesar por chunks
        hash_index = {}
        
        with fiona.open(str(gdb_path), layer=layer_name) as src:
            total_records = len(src)
            print(f"📊 Total registros: {total_records:,}")
        
        # Leer por chunks
        num_chunks = (total_records + self.chunk_size - 1) // self.chunk_size
        
        for chunk_id in range(num_chunks):
            start = chunk_id * self.chunk_size
            end = min(start + self.chunk_size, total_records)
            
            print(f"  Procesando chunk {chunk_id + 1}/{num_chunks}: registros {start:,}-{end:,}")
            
            # Leer chunk
            gdf = gpd.read_file(gdb_path, layer=layer_name, rows=slice(start, end))
            
            # Calcular hashes
            for _, row in gdf.iterrows():
                parcel_no = row.get('PARCEL_NO', '')
                if parcel_no:
                    hash_index[parcel_no] = self.calculate_hash(row.to_dict())
            
            del gdf  # Liberar memoria
        
        # Guardar en cache
        print(f"💾 Guardando índice en cache: {cache_file}")
        with open(cache_file, 'wb') as f:
            pickle.dump(hash_index, f)
        
        return hash_index
    
    def detect_changes(self) -> Tuple[Set[str], Set[str], Set[str]]:
        """
        Detecta cambios entre GDB anterior y nuevo
        
        Returns:
            Tupla con (agregados, modificados, eliminados)
        """
        print("\n" + "="*70)
        print("🔍 DETECTANDO CAMBIOS ENTRE VERSIONES")
        print("="*70)
        
        # Cargar índices de hashes
        print("\n📥 Cargando índices...")
        
        # Índice del GDB anterior
        if self.old_gdb_path and self.old_gdb_path.exists():
            old_hashes = self.load_or_create_hash_index(self.old_gdb_path, "old_gdb")
            self.stats['total_old'] = len(old_hashes)
        else:
            print("ℹ️  No hay GDB anterior (primera ejecución)")
            old_hashes = {}
            self.stats['total_old'] = 0
        
        # Índice del GDB nuevo
        new_hashes = self.load_or_create_hash_index(self.new_gdb_path, "new_gdb")
        self.stats['total_new'] = len(new_hashes)
        
        print(f"\n📊 Registros anteriores: {self.stats['total_old']:,}")
        print(f"📊 Registros nuevos: {self.stats['total_new']:,}")
        
        # Detectar cambios
        print("\n🔄 Comparando...")
        
        old_parcels = set(old_hashes.keys())
        new_parcels = set(new_hashes.keys())
        
        # Parcelas agregadas
        added = new_parcels - old_parcels
        self.stats['added'] = len(added)
        
        # Parcelas eliminadas
        deleted = old_parcels - new_parcels
        self.stats['deleted'] = len(deleted)
        
        # Parcelas modificadas (hash diferente)
        common = old_parcels & new_parcels
        modified = set()
        
        for parcel_no in common:
            if old_hashes[parcel_no] != new_hashes[parcel_no]:
                modified.add(parcel_no)
        
        self.stats['modified'] = len(modified)
        self.stats['unchanged'] = len(common) - len(modified)
        
        print(f"\n✅ CAMBIOS DETECTADOS:")
        print(f"   • Agregados: {self.stats['added']:,}")
        print(f"   • Modificados: {self.stats['modified']:,}")
        print(f"   • Eliminados: {self.stats['deleted']:,}")
        print(f"   • Sin cambios: {self.stats['unchanged']:,}")
        
        return added, modified, deleted
    
    def extract_changes_to_batches(self, added: Set[str], modified: Set[str]):
        """
        Extrae los registros cambiados del GDB nuevo y los guarda en batches
        
        Args:
            added: Set de parcel_no agregados
            modified: Set de parcel_no modificados
        """
        print("\n" + "="*70)
        print("📦 EXTRAYENDO REGISTROS CAMBIADOS A BATCHES")
        print("="*70)
        
        # Limpiar directorio de output
        if self.output_dir.exists():
            shutil.rmtree(self.output_dir)
        self.output_dir.mkdir()
        
        # Combinar todos los cambios
        changed_parcels = added | modified
        
        if not changed_parcels:
            print("ℹ️  No hay cambios para procesar")
            return
        
        print(f"📊 Total de registros a extraer: {len(changed_parcels):,}")
        
        # Obtener capa del GDB
        layers = fiona.listlayers(str(self.new_gdb_path))
        layer_name = layers[0]
        
        # Crear batches
        batch_size = 10000  # Tamaño de cada archivo parquet
        current_batch = []
        batch_id = 0
        processed = 0
        
        # Procesar GDB por chunks
        with fiona.open(str(self.new_gdb_path), layer=layer_name) as src:
            total_records = len(src)
        
        num_chunks = (total_records + self.chunk_size - 1) // self.chunk_size
        
        print(f"📖 Leyendo {num_chunks} chunks del GDB...")
        
        for chunk_id in range(num_chunks):
            start = chunk_id * self.chunk_size
            end = min(start + self.chunk_size, total_records)
            
            # Leer chunk
            gdf = gpd.read_file(self.new_gdb_path, layer=layer_name, rows=slice(start, end))
            
            # Filtrar solo registros cambiados
            changed_in_chunk = gdf[gdf['PARCEL_NO'].isin(changed_parcels)]
            
            if not changed_in_chunk.empty:
                print(f"  Chunk {chunk_id + 1}/{num_chunks}: {len(changed_in_chunk)} cambios encontrados")
                
                # Agregar metadatos
                changed_in_chunk['change_type'] = changed_in_chunk['PARCEL_NO'].apply(
                    lambda x: 'ADDED' if x in added else 'MODIFIED'
                )
                changed_in_chunk['change_detected'] = datetime.now().isoformat()
                
                # Agregar al batch actual
                current_batch.append(changed_in_chunk)
                processed += len(changed_in_chunk)
                
                # Si el batch está lleno, guardarlo
                if sum(len(df) for df in current_batch) >= batch_size:
                    self.save_batch(current_batch, batch_id)
                    batch_id += 1
                    current_batch = []
            
            del gdf  # Liberar memoria
        
        # Guardar último batch si hay datos
        if current_batch:
            self.save_batch(current_batch, batch_id)
            batch_id += 1
        
        print(f"\n✅ Extracción completada:")
        print(f"   • Registros procesados: {processed:,}")
        print(f"   • Batches creados: {batch_id}")
        print(f"   • Directorio: {self.output_dir}")
        
        # Guardar manifiesto
        self.save_manifest(batch_id, added, modified)
    
    def save_batch(self, batch_data: list, batch_id: int):
        """
        Guarda un batch de cambios en formato parquet
        
        Args:
            batch_data: Lista de GeoDataFrames
            batch_id: ID del batch
        """
        if not batch_data:
            return
        
        # Concatenar todos los datos del batch
        combined = pd.concat(batch_data, ignore_index=True)
        
        # Convertir a CRS estándar
        if combined.crs != 'EPSG:4326':
            combined = combined.to_crs('EPSG:4326')
        
        # Guardar como parquet
        output_file = self.output_dir / f"changes_batch_{batch_id:04d}.parquet"
        combined.to_parquet(output_file, compression='snappy')
        
        print(f"  💾 Guardado batch {batch_id}: {len(combined):,} registros -> {output_file.name}")
    
    def save_manifest(self, num_batches: int, added: Set[str], modified: Set[str]):
        """
        Guarda un archivo de manifiesto con información de los cambios
        
        Args:
            num_batches: Número de batches creados
            added: Set de parcelas agregadas
            modified: Set de parcelas modificadas
        """
        manifest = {
            'timestamp': datetime.now().isoformat(),
            'old_gdb': str(self.old_gdb_path) if self.old_gdb_path else None,
            'new_gdb': str(self.new_gdb_path),
            'statistics': self.stats,
            'num_batches': num_batches,
            'batch_files': [
                f"changes_batch_{i:04d}.parquet" 
                for i in range(num_batches)
            ],
            'change_summary': {
                'added_count': len(added),
                'modified_count': len(modified),
                'added_sample': list(added)[:10],  # Primeras 10 para referencia
                'modified_sample': list(modified)[:10]
            }
        }
        
        manifest_file = self.output_dir / 'changes_manifest.json'
        with open(manifest_file, 'w') as f:
            json.dump(manifest, f, indent=2)
        
        print(f"\n📋 Manifiesto guardado: {manifest_file}")
    
    def run(self):
        """
        Ejecuta el proceso completo de detección de cambios
        """
        print("\n" + "="*80)
        print("🔍 DETECTOR DE CAMBIOS - FLORIDA CADASTRAL")
        print("="*80)
        print(f"📅 Fecha: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
        print(f"📁 GDB anterior: {self.old_gdb_path if self.old_gdb_path else 'N/A (primera vez)'}")
        print(f"📁 GDB nuevo: {self.new_gdb_path}")
        print("="*80)
        
        # Detectar cambios
        added, modified, deleted = self.detect_changes()
        
        # Extraer cambios a batches
        if added or modified:
            self.extract_changes_to_batches(added, modified)
        else:
            print("\n✅ No hay cambios para procesar")
        
        # Si hay eliminados, crear lista
        if deleted:
            deleted_file = self.output_dir / 'deleted_parcels.json'
            with open(deleted_file, 'w') as f:
                json.dump(list(deleted), f, indent=2)
            print(f"\n📝 Lista de parcelas eliminadas: {deleted_file}")
        
        print("\n" + "="*80)
        print("✅ DETECCIÓN COMPLETADA")
        print("="*80)
        
        return len(added) + len(modified) > 0  # Retorna True si hay cambios

def main():
    """Función principal"""
    import argparse
    
    parser = argparse.ArgumentParser(description='Detector de cambios entre GDB')
    parser.add_argument('--old-gdb', type=str, help='Path al GDB anterior')
    parser.add_argument('--new-gdb', type=str, required=True, help='Path al GDB nuevo')
    parser.add_argument('--output-dir', type=str, default='./change_batches', 
                      help='Directorio para guardar batches')
    parser.add_argument('--cache-dir', type=str, default='./cache',
                      help='Directorio para cache')
    
    args = parser.parse_args()
    
    # Crear detector
    detector = ChangeDetector(
        old_gdb_path=Path(args.old_gdb) if args.old_gdb else None,
        new_gdb_path=Path(args.new_gdb),
        output_dir=Path(args.output_dir),
        cache_dir=Path(args.cache_dir)
    )
    
    # Ejecutar
    has_changes = detector.run()
    
    # Retornar código de salida
    sys.exit(0 if has_changes else 1)  # 0 = hay cambios, 1 = no hay cambios

if __name__ == "__main__":
    main()