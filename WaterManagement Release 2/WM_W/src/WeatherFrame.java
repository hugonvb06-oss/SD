import java.awt.BorderLayout;
import java.awt.Color;
import java.awt.Component;
import java.awt.Dimension;
import java.awt.FlowLayout;
import java.awt.Font;
import java.awt.GraphicsEnvironment;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowEvent;
import java.time.Instant;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutionException;
import javax.swing.BorderFactory;
import javax.swing.Box;
import javax.swing.BoxLayout;
import javax.swing.JButton;
import javax.swing.JFrame;
import javax.swing.JLabel;
import javax.swing.JOptionPane;
import javax.swing.JPanel;
import javax.swing.JPasswordField;
import javax.swing.JScrollPane;
import javax.swing.JTable;
import javax.swing.ListSelectionModel;
import javax.swing.SwingWorker;
import javax.swing.Timer;
import javax.swing.table.AbstractTableModel;
import javax.swing.table.DefaultTableCellRenderer;

final class WeatherFrame extends JFrame {
    private static final Color BG = new Color(29, 29, 29);
    private static final Color PANEL = new Color(36, 36, 36);
    private static final Color TEXT = new Color(244, 246, 248);
    private static final Color MUTED = new Color(184, 195, 207);
    private static final Color GREEN = new Color(31, 103, 66);
    private static final Color RED = new Color(165, 39, 43);
    private static final Color AMBER = new Color(130, 77, 21);
    private static final DateTimeFormatter CLOCK = DateTimeFormatter.ofPattern("HH:mm:ss")
            .withZone(ZoneId.systemDefault());

    private final WM_W.Controls controls;
    private final CityTable model = new CityTable();
    private final JTable table = new JTable(model);
    private final JPanel card = new JPanel();
    private final JLabel cardTitle = label(26, true, TEXT);
    private final JLabel cardDetail = label(15, false, TEXT);
    private final JLabel cardDelivery = label(14, false, TEXT);
    private final JLabel keyStatus = label(14, false, MUTED);
    private final JLabel message = label(14, false, MUTED);
    private final JButton add = new JButton("Añadir ciudad");
    private final JButton edit = new JButton("Modificar ciudad");
    private final JButton remove = new JButton("Eliminar ciudad");
    private final JButton key = new JButton("Configurar clave");
    private boolean busy;

    static boolean enabled() {
        String mode = System.getenv("WM_GUI");
        return !GraphicsEnvironment.isHeadless() && (mode == null
                || !List.of("false", "0", "no", "off").contains(mode.trim().toLowerCase(Locale.ROOT)));
    }

    WeatherFrame(WM_W.Controls controls, String apiUrl, long intervalMs, Runnable stop) {
        super("WM_W (Release 2) - Control meteorológico");
        this.controls = controls;
        setDefaultCloseOperation(DISPOSE_ON_CLOSE);
        setMinimumSize(new Dimension(790, 498));

        JPanel root = new JPanel(new BorderLayout(0, 12));
        root.setBackground(BG);
        root.setBorder(BorderFactory.createEmptyBorder(18, 22, 14, 22));
        setContentPane(root);

        JPanel header = new JPanel();
        header.setBackground(BG);
        header.setLayout(new BoxLayout(header, BoxLayout.Y_AXIS));
        JLabel title = label(26, true, TEXT);
        title.setText("WM_W · Control meteorológico");
        JLabel subtitle = label(14, false, MUTED);
        subtitle.setText("API Central · " + apiUrl + "    |    Consulta cada " + intervalMs / 1000.0 + " s");
        header.add(title);
        header.add(Box.createVerticalStrut(5));
        header.add(subtitle);
        header.add(Box.createVerticalStrut(4));
        header.add(keyStatus);
        root.add(header, BorderLayout.NORTH);

        card.setLayout(new BoxLayout(card, BoxLayout.Y_AXIS));
        card.setBorder(BorderFactory.createEmptyBorder(16, 20, 16, 20));
        card.add(cardTitle);
        card.add(Box.createVerticalStrut(7));
        card.add(cardDetail);
        card.add(Box.createVerticalStrut(5));
        card.add(cardDelivery);

        table.setBackground(PANEL);
        table.setForeground(TEXT);
        table.setSelectionBackground(new Color(58, 84, 105));
        table.setSelectionForeground(TEXT);
        table.setFillsViewportHeight(true);
        table.setGridColor(new Color(59, 59, 59));
        table.setRowHeight(29);
        table.setSelectionMode(ListSelectionModel.SINGLE_SELECTION);
        table.getTableHeader().setReorderingAllowed(false);
        table.getColumnModel().getColumn(0).setPreferredWidth(185);
        table.getColumnModel().getColumn(2).setPreferredWidth(185);
        table.getColumnModel().getColumn(4).setPreferredWidth(145);
        table.getColumnModel().getColumn(4).setCellRenderer(new DefaultTableCellRenderer() {
            @Override
            public Component getTableCellRendererComponent(JTable source, Object value,
                    boolean selected, boolean focus, int row, int column) {
                Component cell = super.getTableCellRendererComponent(source, value, selected, focus, row, column);
                if (!selected) {
                    WM_W.CityStatus status = model.statuses.get(row);
                    cell.setBackground(color(status));
                    cell.setForeground(TEXT);
                }
                return cell;
            }
        });
        table.getSelectionModel().addListSelectionListener(event -> {
            if (!event.getValueIsAdjusting()) showSelection();
        });
        JScrollPane scroll = new JScrollPane(table);
        scroll.getViewport().setBackground(PANEL);
        JPanel center = new JPanel(new BorderLayout(0, 12));
        center.setOpaque(false);
        center.add(card, BorderLayout.NORTH);
        center.add(scroll, BorderLayout.CENTER);
        root.add(center, BorderLayout.CENTER);

        JPanel buttons = new JPanel(new FlowLayout(FlowLayout.LEFT, 8, 0));
        buttons.setOpaque(false);
        for (JButton button : List.of(add, edit, remove, key)) {
            button.setFont(button.getFont().deriveFont(Font.BOLD));
            buttons.add(button);
        }
        add.addActionListener(event -> editCity(null));
        edit.addActionListener(event -> editCity(selectedCity()));
        remove.addActionListener(event -> removeCity());
        key.addActionListener(event -> configureKey());
        JPanel footer = new JPanel(new BorderLayout(0, 9));
        footer.setOpaque(false);
        footer.add(buttons, BorderLayout.NORTH);
        message.setText("Selecciona una ciudad para ver el detalle de su última lectura.");
        footer.add(message, BorderLayout.SOUTH);
        root.add(footer, BorderLayout.SOUTH);

        Timer refresh = new Timer(750, event -> refresh());
        addWindowListener(new WindowAdapter() {
            @Override
            public void windowClosed(WindowEvent event) {
                refresh.stop();
                stop.run();
            }
        });
        refresh();
        refresh.start();
        setSize(980, 590);
        setLocationByPlatform(true);
    }

    private void refresh() {
        WM_W.WeatherLocation selected = selectedCity();
        List<WM_W.WeatherLocation> cities = controls.locations();
        model.refresh(cities);
        if (!cities.isEmpty() && selectedCity() == null) {
            int index = Math.max(0, cities.indexOf(selected));
            table.setRowSelectionInterval(index, index);
        }
        keyStatus.setText(controls.hasApiKey() ? "OpenWeather · clave configurada" : "OpenWeather · falta la clave");
        showSelection();
    }

    private WM_W.WeatherLocation selectedCity() {
        int row = table.getSelectedRow();
        return row >= 0 && row < model.cities.size() ? model.cities.get(row) : null;
    }

    private void showSelection() {
        WM_W.WeatherLocation city = selectedCity();
        edit.setEnabled(!busy && city != null);
        remove.setEnabled(!busy && city != null);
        if (city == null) {
            card.setBackground(PANEL);
            cardTitle.setText("Sin ciudades monitorizadas");
            cardDetail.setText("Añade una ciudad para consultar el clima.");
            cardDelivery.setText(" ");
            return;
        }

        WM_W.CityStatus status = model.statuses.get(table.getSelectedRow());
        WM_W.WeatherReading reading = status.reading;
        card.setBackground(color(status));
        cardTitle.setText(city.getQuery() + " · " + state(status));
        if (reading == null) {
            cardDetail.setText(status.weatherFailed ? "OpenWeather no ha devuelto una lectura."
                    : "Esperando la primera lectura.");
            cardDelivery.setText(" ");
            return;
        }
        String weather = reading.description.isBlank() ? reading.weatherMain : reading.description;
        cardDetail.setText(temperature(reading) + "   ·   " + weather + "   ·   Lluvia "
                + (reading.rain ? "sí" : "no") + "   ·   " + CLOCK.format(Instant.parse(reading.observedAt)));
        cardDelivery.setText(status.weatherFailed ? "Se muestra la última lectura disponible."
                : status.sent ? "API Central · estado confirmado" : "API Central · aviso pendiente de confirmación");
    }

    private void editCity(WM_W.WeatherLocation city) {
        String query = JOptionPane.showInputDialog(this, "Ciudad y país (por ejemplo, Alicante, ES)",
                city == null ? "" : city.getQuery());
        if (query != null) perform(() -> controls.saveCity(city, query));
    }

    private void removeCity() {
        WM_W.WeatherLocation city = selectedCity();
        if (city != null && JOptionPane.showConfirmDialog(this, "¿Dejar de vigilar " + city.getQuery() + "?",
                "Eliminar ciudad", JOptionPane.YES_NO_OPTION) == JOptionPane.YES_OPTION) {
            perform(() -> controls.removeCity(city));
        }
    }

    private void configureKey() {
        JPasswordField field = new JPasswordField(30);
        if (JOptionPane.showConfirmDialog(this, field, "Clave de OpenWeather",
                JOptionPane.OK_CANCEL_OPTION, JOptionPane.PLAIN_MESSAGE) == JOptionPane.OK_OPTION) {
            char[] chars = field.getPassword();
            String value = new String(chars);
            Arrays.fill(chars, (char) 0);
            field.setText("");
            perform(() -> WM_W.Controls.setApiKey(value));
        }
    }

    private void perform(Callable<String> action) {
        busy = true;
        add.setEnabled(false);
        key.setEnabled(false);
        showSelection();
        message.setText("Aplicando cambio…");
        new SwingWorker<String, Void>() {
            @Override
            protected String doInBackground() throws Exception {
                return action.call();
            }

            @Override
            protected void done() {
                if (!isDisplayable()) return;
                busy = false;
                add.setEnabled(true);
                key.setEnabled(true);
                try {
                    message.setText(get());
                } catch (ExecutionException error) {
                    String detail = error.getCause().getMessage();
                    message.setText("No se pudo aplicar el cambio.");
                    JOptionPane.showMessageDialog(WeatherFrame.this, detail, "WM_W", JOptionPane.ERROR_MESSAGE);
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    message.setText("Operación interrumpida.");
                }
                refresh();
            }
        }.execute();
    }

    private static String state(WM_W.CityStatus status) {
        if (status.weatherFailed) return "Sin datos nuevos";
        if (status.reading == null) return "En espera";
        if (!status.reading.adverse) return "Favorable";
        if (status.reading.freezing && status.reading.rain) return "Alerta · lluvia y frío";
        return status.reading.rain ? "Alerta · lluvia" : "Alerta · frío";
    }

    private static Color color(WM_W.CityStatus status) {
        if (status.weatherFailed) return AMBER;
        if (status.reading == null) return PANEL;
        return status.reading.adverse ? RED : GREEN;
    }

    private static String temperature(WM_W.WeatherReading reading) {
        return String.format(Locale.getDefault(), "%.1f °C", reading.temperatureC);
    }

    private static JLabel label(int size, boolean bold, Color color) {
        JLabel label = new JLabel();
        label.setForeground(color);
        label.setFont(label.getFont().deriveFont(bold ? Font.BOLD : Font.PLAIN, (float) size));
        return label;
    }

    private final class CityTable extends AbstractTableModel {
        private final String[] columns = {"Ciudad", "Temperatura", "Condiciones", "Lluvia", "Estado", "Última lectura"};
        private List<WM_W.WeatherLocation> cities = List.of();
        private List<WM_W.CityStatus> statuses = List.of();

        void refresh(List<WM_W.WeatherLocation> updated) {
            List<WM_W.CityStatus> next = new java.util.ArrayList<>();
            for (WM_W.WeatherLocation city : updated) next.add(controls.status(city));
            boolean changed = !cities.equals(updated);
            boolean readingsChanged = !statuses.equals(next);
            cities = updated;
            statuses = next;
            if (changed) fireTableDataChanged();
            else if (readingsChanged && !cities.isEmpty()) fireTableRowsUpdated(0, cities.size() - 1);
        }

        @Override public int getRowCount() { return cities.size(); }
        @Override public int getColumnCount() { return columns.length; }
        @Override public String getColumnName(int column) { return columns[column]; }

        @Override
        public Object getValueAt(int row, int column) {
            WM_W.CityStatus status = statuses.get(row);
            WM_W.WeatherReading reading = status.reading;
            switch (column) {
                case 0: return cities.get(row).getQuery();
                case 1: return reading == null ? "—" : temperature(reading);
                case 2: return reading == null ? "—" : reading.description.isBlank() ? reading.weatherMain : reading.description;
                case 3: return reading == null ? "—" : reading.rain ? "Sí" : "No";
                case 4: return state(status);
                default: return reading == null ? "—" : CLOCK.format(Instant.parse(reading.observedAt));
            }
        }
    }
}
