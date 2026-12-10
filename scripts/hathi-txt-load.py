import argparse, os, re
from unicodedata import normalize
from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import col, collect_list, explode, length, sort_array, struct, udf
import pyspark.sql.functions as f
from io import StringIO, BytesIO

def chunkText(f):
    res = []
    pos = 0
    book = re.sub(r'\-\d+\.txt$', '', os.path.basename(f[0])).replace('-', '.')
    meta = {}
    for chunk in f[1].split('\f'):
        if pos == 0:
            key = ''
            for line in chunk.split('\n'):
                m = re.match(r'^(\S+):\s+(\S.*)', line)
                if m:
                    key = m[1].lower()
                    meta[key] = m[2]
                else:
                    m = re.match(r'^\t\s*(\S.*)', line)
                    if m and key != '':
                        meta[key] += ' ' + m[1]
                    else:
                        key = ''
            if 'publisher' in meta:
                m = re.search(r',\s*(\d{4})(\-(\d{4}))?\.?$', meta['publisher'])
                if m:
                    meta['date1_src'] = m[1]
                    if m[3] != '':
                        meta['date2_src'] = m[3]
                meta['publisher'] = re.sub(r',\s*\d{4}(\-\d{4})?\.?$', '', meta['publisher'])
            pos += 1
            continue
        m = re.match(r'\s*##\s*p\.\s*(\S+)\s*\(#\d+\)', chunk)
        pno = m[1] if m else None
        chunk = re.sub(r'^\s*##\s*p.\s*\S*\s*\(#\d+\) #+\s*', '', chunk)
        res.append(Row(id=('%s_%04d' % (book, pos)), book=book, pos=pos, pno=pno,
                       title=meta.get('title', None),
                       author=meta.get('author', None),
                       publisher=meta.get('publisher', None),
                       date1_src=meta.get('date1_src', None), date2_src=meta.get('date2_src', None),
                       text=normalize('NFD', chunk)))
        pos += 1
    return res

if __name__ == '__main__':
    parser = argparse.ArgumentParser(description='Load HathiTrust text files',
                                     formatter_class=argparse.ArgumentDefaultsHelpFormatter)
    parser.add_argument('inputPath', metavar='<input path>', help='input path')
    parser.add_argument('outputPath', metavar='<output path>', help='output path')

    config = parser.parse_args()
    spark = SparkSession.builder.appName('Load HathiTrust text files').getOrCreate()

    spark.sparkContext.wholeTextFiles(config.inputPath
        ).flatMap(lambda f: chunkText(f)
        ).toDF('struct<id: string, book: string, pos: int, pno: string, title: string, author: string, publisher: string, date1_src: string, date2_src: string, text: string>'
        ).write.json(config.outputPath, mode='overwrite')

    spark.stop()
