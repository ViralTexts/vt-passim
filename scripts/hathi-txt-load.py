import argparse, os, re
from pyspark.sql import SparkSession, Row
from pyspark.sql.functions import col, collect_list, explode, length, sort_array, struct, udf
import pyspark.sql.functions as f
from io import StringIO, BytesIO

def chunkText(f):
    res = []
    seq = 0
    book = re.sub(r'\.txt$', '', os.path.basename(f[0]))
    for chunk in f[1].split('\f'):
        m = re.match(r'\s*##\s*p\.\s*(\S+)\s*\(#\d+\)', chunk)
        pno = m[1] if m else None
        chunk = re.sub(r'^\s*##\s*p.\s*\S*\s*\(#\d+\) #+\s*', '', chunk)
        res.append(Row(id=('%s_%04d' % (book, seq)), book=book, seq=seq, pno=pno, text=chunk))
        seq += 1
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
        ).toDF(
        ).write.json(config.outputPath)

    spark.stop()
