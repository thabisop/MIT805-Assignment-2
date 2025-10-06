package io.bach;

import java.util.Locale;

public class util {
  public static String ext(String path) {
    int i = path.lastIndexOf('.');
    return (i >= 0) ? path.substring(i).toLowerCase(Locale.ROOT) : "";
  }
  public static String labelFromPath(String path) {
    String s = path.toLowerCase(Locale.ROOT);
    if (s.contains("normal") || s.contains("control")) return "normal";
    if (s.contains("benign")) return "benign";
    if (s.contains("in_situ") || s.contains("in-situ") || s.contains("insitu") || s.contains("dcis")) return "in_situ";
    if (s.contains("invasive") || s.contains("inv_ca")) return "invasive";
    if (s.contains("malignant") || s.contains("carcinoma") || s.contains("tumor") || s.contains("tumour")) return "malignant";
    return "unknown";
  }
  public static String acquisitionFromPath(String path) {
    String s = path.toLowerCase(Locale.ROOT);
    if (s.contains("thumb")) return "thumbnail";
    if (s.contains("wsi") || s.contains("whole-slide") || s.contains("wholeslide")) return "wsi";
    if (s.contains("patch") || s.contains("tile") || s.contains("tiles") || s.contains("roi")) return "patch";
    return "unspecified";
  }
}
