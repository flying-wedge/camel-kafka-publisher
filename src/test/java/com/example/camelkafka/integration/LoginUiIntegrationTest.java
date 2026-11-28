package com.example.camelkafka.integration;

import com.example.camelkafka.observability.CspNonceFilter;
import org.jsoup.Jsoup;
import org.jsoup.nodes.Document;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.security.test.context.support.WithMockUser;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;

import static org.assertj.core.api.Assertions.assertThat;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestBuilders.formLogin;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestBuilders.logout;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.authenticated;
import static org.springframework.security.test.web.servlet.response.SecurityMockMvcResultMatchers.unauthenticated;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.redirectedUrl;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * Exercises the server-rendered login page and the form-login flow end to end.
 */
@SpringBootTest(properties = "camel.component.kafka.brokers=localhost:9092")
@AutoConfigureMockMvc
@DisplayName("Integration Tests - Login UI")
class LoginUiIntegrationTest {

    @Autowired
    private MockMvc mockMvc;

    @Test
    @DisplayName("Renders a secure login form with CSRF protection and no inline handlers")
    void rendersLoginPage() throws Exception {
        MvcResult result = mockMvc.perform(get("/login"))
                .andExpect(status().isOk())
                .andExpect(header().string("X-Frame-Options", "DENY"))
                .andExpect(header().exists(CspNonceFilter.HEADER_NAME))
                .andReturn();

        String html = result.getResponse().getContentAsString();
        Document document = Jsoup.parse(html);

        assertThat(document.title()).isEqualTo("Admin Login - Camel Kafka Middleware");
        assertThat(document.selectFirst("h1").text()).isEqualTo("Admin Portal");
        assertThat(document.selectFirst("form[action='/login']")).isNotNull();
        assertThat(document.selectFirst("input[name=username]")).isNotNull();
        assertThat(document.selectFirst("input[name=password]")).isNotNull();
        assertThat(document.selectFirst("input[name=password]").attr("type")).isEqualTo("password");
        assertThat(document.selectFirst("input[name=_csrf]")).isNotNull();
        assertThat(document.selectFirst("button[type=submit]").text()).contains("Sign In");
        assertThat(html).doesNotContain("cdn.jsdelivr.net");
        assertThat(document.getAllElements().stream()
                .flatMap(element -> element.attributes().asList().stream())
                .map(attribute -> attribute.getKey().toLowerCase(java.util.Locale.ROOT))
                .filter(key -> key.startsWith("on"))
                .toList()).isEmpty();
    }

    @Test
    @DisplayName("Accepts configured credentials and redirects to the dashboard")
    void acceptsValidCredentials() throws Exception {
        mockMvc.perform(formLogin("/login").user("admin").password("admin123"))
                .andExpect(authenticated().withUsername("admin"))
                .andExpect(redirectedUrl("/admin/dashboard"));
    }

    @Test
    @DisplayName("Rejects invalid credentials and stays anonymous")
    void rejectsInvalidCredentials() throws Exception {
        mockMvc.perform(formLogin("/login").user("admin").password("wrong-password"))
                .andExpect(unauthenticated())
                .andExpect(redirectedUrl("/login?error=true"));
    }

    @Test
    @WithMockUser(username = "user", roles = "USER")
    @DisplayName("Prevents a publishing user from opening the admin dashboard")
    void publishingUserCannotOpenDashboard() throws Exception {
        mockMvc.perform(get("/admin/dashboard"))
                .andExpect(status().isForbidden());
    }

    @Test
    @WithMockUser(username = "admin", roles = "ADMIN")
    @DisplayName("Logs out and redirects to the logout confirmation page")
    void logsOut() throws Exception {
        mockMvc.perform(logout("/logout"))
                .andExpect(unauthenticated())
                .andExpect(redirectedUrl("/login?logout=true"));
    }
}
