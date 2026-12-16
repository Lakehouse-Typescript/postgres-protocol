/* Test-only bridge to the platform GSSAPI library. */
#include <gssapi/gssapi.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void print_hex(const void *data, size_t length) {
  const unsigned char *bytes = data;
  for (size_t i = 0; i < length; i++) printf("%02x", bytes[i]);
}

static unsigned char *read_hex(const char *text, size_t *length) {
  *length = strlen(text) / 2;
  unsigned char *bytes = malloc(*length + 1);
  if (bytes == NULL) exit(2);
  for (size_t i = 0; i < *length; i++) {
    unsigned value = 0;
    sscanf(text + 2 * i, "%2x", &value);
    bytes[i] = value;
  }
  return bytes;
}

int main(int argc, char **argv) {
  OM_uint32 minor, major, flags = 0;
  gss_ctx_id_t context = GSS_C_NO_CONTEXT;
  gss_name_t target = GSS_C_NO_NAME, peer = GSS_C_NO_NAME;
  int initiator = argc > 1 && strcmp(argv[1], "client") == 0;
  const OM_uint32 required = GSS_C_MUTUAL_FLAG | GSS_C_REPLAY_FLAG |
    GSS_C_SEQUENCE_FLAG | GSS_C_CONF_FLAG | GSS_C_INTEG_FLAG;

  if (initiator) {
    if (argc < 3) return 2;
    gss_buffer_desc name = {strlen(argv[2]), (void *) argv[2]};
    major = gss_import_name(&minor, &name, GSS_C_NT_HOSTBASED_SERVICE, &target);
    if (GSS_ERROR(major)) return 2;
  }

  char *line = NULL;
  size_t capacity = 0;
  while (getline(&line, &capacity, stdin) > 0) {
    size_t length = strlen(line);
    while (length && (line[length - 1] == '\n' || line[length - 1] == '\r')) {
      line[--length] = 0;
    }
    char command = line[0];
    size_t size;
    unsigned char *bytes = read_hex(length > 2 ? line + 2 : "", &size);
    gss_buffer_desc input = {size, bytes}, output = GSS_C_EMPTY_BUFFER;
    int confidential = 0;

    if (command == 'S') {
      if (initiator) {
        major = gss_init_sec_context(&minor, GSS_C_NO_CREDENTIAL, &context,
          target, GSS_C_NO_OID, required, 0, GSS_C_NO_CHANNEL_BINDINGS,
          size ? &input : GSS_C_NO_BUFFER, NULL, &output, &flags, NULL);
      } else {
        major = gss_accept_sec_context(&minor, &context, GSS_C_NO_CREDENTIAL,
          &input, GSS_C_NO_CHANNEL_BINDINGS, &peer, NULL, &output, &flags, NULL, NULL);
      }
      confidential = major == GSS_S_COMPLETE;
      if (confidential && (flags & required) != required) {
        fprintf(stderr, "Required GSS flags were not negotiated\n");
        return 3;
      }
    } else if (command == 'W') {
      major = gss_wrap(&minor, context, 1, GSS_C_QOP_DEFAULT, &input, &confidential, &output);
    } else if (command == 'U') {
      major = gss_unwrap(&minor, context, &input, &output, &confidential, NULL);
    } else {
      free(bytes);
      break;
    }
    free(bytes);

    if (major != GSS_S_COMPLETE && !(command == 'S' && major == GSS_S_CONTINUE_NEEDED)) {
      printf("ERR %u %u\n", major, minor);
    } else {
      printf("OK %d ", confidential);
      print_hex(output.value, output.length);
      if (command == 'S' && !initiator && major == GSS_S_COMPLETE && peer != GSS_C_NO_NAME) {
        gss_buffer_desc name = GSS_C_EMPTY_BUFFER;
        gss_display_name(&minor, peer, &name, NULL);
        printf(" ");
        print_hex(name.value, name.length);
        gss_release_buffer(&minor, &name);
      }
      printf("\n");
    }
    gss_release_buffer(&minor, &output);
    fflush(stdout);
  }

  if (context != GSS_C_NO_CONTEXT) gss_delete_sec_context(&minor, &context, GSS_C_NO_BUFFER);
  if (target != GSS_C_NO_NAME) gss_release_name(&minor, &target);
  if (peer != GSS_C_NO_NAME) gss_release_name(&minor, &peer);
  free(line);
  return 0;
}
