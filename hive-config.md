
SET mapreduce.map.java.opts=-Xmx12288m;
SET mapreduce.reduce.java.opts=-Xmx12288m;
SET mapred.java.child.opts=-Xmx12288m;
SET io.sort.mb=100;
SET mapreduce.map.memory.mb=12288;
SET mapreduce.reduce.memory.mb=12288;


set hive.exec.dynamic.partition.mode=nonstrict;
set hive.exec.dynamic.partition=true;
set hive.exec.max.dynamic.partitions.pernode=3000;
set hive.exec.max.dynamic.partitions=5000;
set hive.exec.max.created.files=900000;
set mapreduce.reduce.memory.mb=6144;
set mapred.reduce.tasks=365;
set mapreduce.map.memory.mb=9000;
set mapreduce.map.java.opts=-Xmx7200m;
set mapreduce.reduce.memory.mb=9000;
set mapreduce.reduce.java.opts=-Xmx7200m;
