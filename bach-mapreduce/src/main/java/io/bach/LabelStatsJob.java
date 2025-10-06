package io.bach;

import java.io.IOException;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.mapreduce.lib.input.TextInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

public class LabelStatsJob {

  public static class Map extends Mapper<LongWritable, Text, Text, Text> {
    private final Text k = new Text();
    private final Text v = new Text();

    @Override
    protected void map(LongWritable off, Text line, Context ctx) throws IOException, InterruptedException {
      // path ext label acq bytes width height pages
      String[] f = line.toString().split("\t");
      if (f.length < 8) return;
      String label = (f[2] == null || f[2].isEmpty()) ? "unknown" : f[2];
      k.set(label);
      v.set("1," + f[5] + "," + f[6] + "," + f[4]);  // 1,w,h,bytes
      ctx.write(k, v);
    }
  }

  public static class Reduce extends Reducer<Text, Text, Text, Text> {
    private final Text out = new Text();

    @Override
    protected void reduce(Text label, Iterable<Text> vals, Context ctx) throws IOException, InterruptedException {
      long n=0, sumW=0, sumH=0, minW=Long.MAX_VALUE, maxW=Long.MIN_VALUE, minH=Long.MAX_VALUE, maxH=Long.MIN_VALUE, sumB=0;
      for (Text t : vals) {
        String[] f = t.toString().split(",");
        if (f.length != 4) continue;
        long w = parse(f[1]), h = parse(f[2]), b = parse(f[3]);
        n++;
        if (w>0){ sumW+=w; minW=Math.min(minW,w); maxW=Math.max(maxW,w); }
        if (h>0){ sumH+=h; minH=Math.min(minH,h); maxH=Math.max(maxH,h); }
        if (b>0){ sumB+=b; }
      }
      double avgW = (n>0 && sumW>0) ? (sumW*1.0/n) : -1;
      double avgH = (n>0 && sumH>0) ? (sumH*1.0/n) : -1;
      double avgMB = (n>0) ? (sumB / (1024.0*1024.0) / n) : -1;
      String s = String.format("count=%d\tavgW=%.1f\tavgH=%.1f\tminW=%d\tmaxW=%d\tminH=%d\tmaxH=%d\tavgMB=%.2f",
              n, avgW, avgH,
              (minW==Long.MAX_VALUE?-1:minW), (maxW==Long.MIN_VALUE?-1:maxW),
              (minH==Long.MAX_VALUE?-1:minH), (maxH==Long.MIN_VALUE?-1:maxH),
              avgMB);
      out.set(s);
      ctx.write(label, out);
    }
    private long parse(String s){ try{ return Long.parseLong(s);}catch(Exception e){return -1;} }
  }

  public static void main(String[] args) throws Exception {
    // Allow multiple meta inputs; last arg is the output dir
    if (args.length < 2) {
      System.err.println("Usage: LabelStatsJob <inputMeta1> [<inputMeta2> ...] <outputDir>");
      System.exit(1);
    }
    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "label-stats");
    job.setJarByClass(LabelStatsJob.class);

    job.setInputFormatClass(TextInputFormat.class);
    for (int i = 0; i < args.length - 1; i++) {
      TextInputFormat.addInputPath(job, new Path(args[i]));
    }
    job.setMapperClass(Map.class);
    job.setReducerClass(Reduce.class);
    job.setMapOutputKeyClass(Text.class);
    job.setMapOutputValueClass(Text.class);
    job.setOutputKeyClass(Text.class);
    job.setOutputValueClass(Text.class);
    TextOutputFormat.setOutputPath(job, new Path(args[args.length - 1]));

    System.exit(job.waitForCompletion(true) ? 0 : 2);
  }
}
