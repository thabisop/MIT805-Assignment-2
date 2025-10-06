package io.bach;

import java.io.IOException;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.io.NullWritable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.input.FileInputFormat;
import org.apache.hadoop.mapreduce.lib.input.FileSplit;

public class FilePathInputFormat extends FileInputFormat<Text, NullWritable> {

  @Override
  protected boolean isSplitable(JobContext context, Path filename) { return false; }

  @Override
  public RecordReader<Text, NullWritable> createRecordReader(InputSplit split, TaskAttemptContext ctx)
      throws IOException {
    return new RecordReader<Text, NullWritable>() {
      private boolean emitted = false;
      private Text key = new Text();
      @Override public void initialize(InputSplit split, TaskAttemptContext context) throws IOException {
        key.set(((FileSplit) split).getPath().toString());
      }
      @Override public boolean nextKeyValue() { if (emitted) return false; emitted = true; return true; }
      @Override public Text getCurrentKey() { return key; }
      @Override public NullWritable getCurrentValue() { return NullWritable.get(); }
      @Override public float getProgress() { return emitted ? 1f : 0f; }
      @Override public void close() {}
    };
  }
}
