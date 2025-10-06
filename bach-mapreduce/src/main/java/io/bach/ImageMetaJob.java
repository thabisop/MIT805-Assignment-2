package io.bach;

import java.io.IOException;
import java.util.Iterator;

import javax.imageio.ImageIO;
import javax.imageio.ImageReader;
import javax.imageio.stream.ImageInputStream;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Job;
import org.apache.hadoop.mapreduce.Mapper;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.output.TextOutputFormat;

/**
 * Job 1: map-only job that emits one TSV row per image file:
 * path  ext  label  acq  bytes  width  height  pages
 */
public class ImageMetaJob {

  public static class Map extends Mapper<Text, NullWritable, NullWritable, Text> {
    private final Text out = new Text();

    // include common WSI formats + common rasters
    private static final String IMG_EXT_REGEX =
        "\\.(tif|tiff|svs|ndpi|scn|mrxs|png|jpg|jpeg|bmp)$";

    @Override
    protected void setup(Context context) {
      // discover TwelveMonkeys ImageIO plugins bundled in the shaded JAR
      ImageIO.scanForPlugins();
    }

    @Override
    protected void map(Text key, NullWritable value, Context ctx) throws IOException, InterruptedException {
      String pathStr = key.toString();
      Path p = new Path(pathStr);
      FileSystem fs = p.getFileSystem(ctx.getConfiguration());

      // basic file stats
      FileStatus st = fs.getFileStatus(p);
      long bytes = st.getLen();
      String ext   = util.ext(pathStr);
      String label = util.labelFromPath(pathStr);
      String acq   = util.acquisitionFromPath(pathStr);

      int width = -1, height = -1, pages = 1;

      // try to read headers for supported types; never decode full rasters
      if (ext.matches(IMG_EXT_REGEX)) {
        try (FSDataInputStream in = fs.open(p);
             ImageInputStream iis = ImageIO.createImageInputStream(in)) {

          // (1) auto-detect reader from the stream
          Iterator<ImageReader> it = ImageIO.getImageReaders(iis);

          // (2) fallback: force a TIFF reader for typical WSI containers
          if (!it.hasNext() && ext.matches("\\.(tif|tiff|svs|ndpi|scn|mrxs)$")) {
            it = ImageIO.getImageReadersByFormatName("TIFF");
          }

          if (it.hasNext()) {
            ImageReader r = it.next();
            // seekForwardOnly=false, ignoreMetadata=true → header-only, safe seeking
            r.setInput(iis, /*seekForwardOnly*/ false, /*ignoreMetadata*/ true);
            try {
              try { pages = Math.max(1, r.getNumImages(true)); } catch (Exception e) { pages = 1; }
              int maxW = -1, maxH = -1;
              for (int i = 0; i < pages; i++) {
                try {
                  int w = r.getWidth(i), h = r.getHeight(i);
                  if (w > maxW) { maxW = w; maxH = h; }
                } catch (Exception ignore) {}
              }
              width = maxW; height = maxH;
            } finally {
              r.dispose();
            }
          }
        } catch (Exception ignore) {
          // leave defaults (-1); still emit a row
        }
      }

      // TSV row: path  ext  label  acq  bytes  width  height  pages
      out.set(pathStr + "\t" + ext + "\t" + label + "\t" + acq + "\t" +
              bytes   + "\t" + width + "\t" + height + "\t" + pages);
      ctx.write(NullWritable.get(), out);
    }
  }

  public static void main(String[] args) throws Exception {
    // allow multiple input dirs; last arg is the output dir
    if (args.length < 2) {
      System.err.println("Usage: ImageMetaJob <inputDir1> [<inputDir2> ...] <outputDir>");
      System.exit(1);
    }

    Configuration conf = new Configuration();
    Job job = Job.getInstance(conf, "image-metadata");
    job.setJarByClass(ImageMetaJob.class);

    // input format: one record per file path
    job.setInputFormatClass(FilePathInputFormat.class);
    // recurse into subfolders (WSI/, Photos/, thumbnails/, etc.)
    FileInputFormat.setInputDirRecursive(job, true);
    // add all input dirs except the last arg
    for (int i = 0; i < args.length - 1; i++) {
      FileInputFormat.addInputPath(job, new Path(args[i]));
    }

    job.setMapperClass(Map.class);
    job.setNumReduceTasks(0); // map-only

    job.setOutputKeyClass(NullWritable.class);
    job.setOutputValueClass(Text.class);
    TextOutputFormat.setOutputPath(job, new Path(args[args.length - 1]));

    System.exit(job.waitForCompletion(true) ? 0 : 2);
  }
}
